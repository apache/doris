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

package org.apache.doris.datasource.iceberg;

import com.google.cloud.NoCredentials;
import com.google.cloud.PageImpl;
import com.google.cloud.ReadChannel;
import com.google.cloud.WriteChannel;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.ByteStreams;
import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.alias.CredentialProvider;
import org.apache.hadoop.security.alias.CredentialProviderFactory;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SerializableSupplier;
import org.apache.iceberg.util.SerializationUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

class NativeGcsOperatorAdcTest {
    private static final String LOCATION = "gs://fixture-bucket/private/metadata.json";
    private static final String REGIONAL = "https://storage.us-central1.rep.googleapis.com";
    private static final String KEY = Base64.getEncoder().encodeToString(new byte[32]);

    private static FileIO delegate(NativeGcsResolvingFileIO io) {
        return delegate(io, LOCATION);
    }

    private static FileIO delegate(NativeGcsResolvingFileIO io, String location) {
        try {
            Method method = NativeGcsResolvingFileIO.class.getDeclaredMethod("io", String.class);
            method.setAccessible(true);
            return (FileIO) method.invoke(io, location);
        } catch (InvocationTargetException invocation) {
            if (invocation.getCause() instanceof RuntimeException) {
                throw (RuntimeException) invocation.getCause();
            }
            if (invocation.getCause() instanceof Error) {
                throw (Error) invocation.getCause();
            }
            throw new AssertionError(invocation.getCause());
        } catch (ReflectiveOperationException failure) {
            throw new AssertionError(failure);
        }
    }

    private static Configuration configuration() {
        Configuration conf = new Configuration(false);
        conf.set("fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem");
        conf.set("fs.gs.auth.type", "APPLICATION_DEFAULT");
        conf.set("fs.gs.storage.root.url", REGIONAL + "/");
        return conf;
    }

    private static NativeGcsResolvingFileIO resolver(Configuration conf, Map<String, String> properties,
            boolean serialized) {
        Map<String, String> effective = new HashMap<>(properties);
        effective.putIfAbsent("gcs.user-project", "fixture-billing");
        return configuredResolver(conf, effective, serialized);
    }

    private static NativeGcsResolvingFileIO configuredResolver(Configuration conf, Map<String, String> properties,
            boolean serialized) {
        NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO();
        original.setConf(conf);
        original.initialize(properties);
        if (!serialized) {
            return original;
        }
        try (NativeGcsResolvingFileIO source = original) {
            return SerializationUtil.deserializeFromBytes(SerializationUtil.serializeToBytes(source));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesRegionalDestination(boolean serialized) {
        try (NativeGcsResolvingFileIO io = resolver(configuration(), ImmutableMap.of(), serialized)) {
            Assertions.assertEquals(REGIONAL, new GCPProperties(delegate(io).properties()).serviceHost().get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void checksEffectiveAnalyticsCoreOptionBeforeOpeningInput(boolean serialized) {
        String option = "gcs.analytics-core.enabled";
        try (NativeGcsResolvingFileIO io = configuredResolver(configuration(), ImmutableMap.of(option, "true"), serialized)) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> io.newInputFile(LOCATION));
            Assertions.assertTrue(error.getMessage().contains(option));
            io.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/private/",
                    ImmutableMap.of(option, "false"))));
            Assertions.assertEquals(LOCATION, io.newInputFile(LOCATION).location());
            io.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/private/",
                    ImmutableMap.of(option, "true"))));
            Assertions.assertThrows(IllegalArgumentException.class, () -> io.newInputFile(LOCATION));
        }
    }

    @Test
    void retainsTheDefaultDestination() {
        Configuration conf = configuration();
        conf.unset("fs.gs.storage.root.url");
        try (NativeGcsResolvingFileIO io = resolver(conf, ImmutableMap.of(), false)) {
            Assertions.assertEquals("https://storage.googleapis.com",
                    new GCPProperties(delegate(io).properties()).serviceHost().get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void globalHadoopAdcRetainsItsProxy(boolean serialized) {
        Configuration conf = new Configuration(false);
        conf.set("google.cloud.auth.type", "APPLICATION_DEFAULT");
        conf.set("google.cloud.proxy.address", "proxy.example.invalid:8080");
        try (NativeGcsResolvingFileIO io = resolver(conf, ImmutableMap.of(), serialized)) {
            // The release recognizes global Hadoop auth as an identity even without fs.gs.impl.
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class, () -> delegate(io));
            Assertions.assertTrue(error.getMessage().contains("google.cloud.proxy.address"));
        }
    }

    @Test
    void rejectsAnInvalidInheritedDestination() {
        Configuration conf = configuration();
        conf.set("fs.gs.storage.root.url", "http://127.0.0.1:1/");
        try (NativeGcsResolvingFileIO io = resolver(conf, ImmutableMap.of(), false)) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class, () -> delegate(io));
            Assertions.assertTrue(error.getMessage().contains("fs.gs.storage.root.url"));
            Assertions.assertFalse(error.getMessage().contains("127.0.0.1"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://storage.example.invalid", "http://storage.googleapis.com",
            "https://storage.googleapis.com:8443", "https://storage.googleapis.com/path",
            "https://storage.googleapis.com/?query=value", "https://user@storage.googleapis.com"})
    void rejectsInvalidOperatorAdcDestination(String host) {
        try (NativeGcsResolvingFileIO io = resolver(configuration(), ImmutableMap.of("gcs.service.host", host), false)) {
            Assertions.assertThrows(IllegalArgumentException.class, () -> delegate(io));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void validatesFinalScopedDestination(boolean serialized) {
        try (NativeGcsResolvingFileIO original = resolver(configuration(), ImmutableMap.of(), false)) {
            original.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/private/",
                    ImmutableMap.of("gcs.service.host", "https://storage.example.invalid"))));
            try (NativeGcsResolvingFileIO io = serialized
                    ? SerializationUtil.deserializeFromBytes(SerializationUtil.serializeToBytes(original)) : original) {
                Assertions.assertThrows(IllegalArgumentException.class, () -> delegate(io));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://storage.europe-west1.rep.googleapis.com",
            "https://storage.europe-west1.rep.googleapis.com/"})
    void preservesValidatedSdkOverride(String host) {
        try (NativeGcsResolvingFileIO io = resolver(configuration(), ImmutableMap.of("gcs.service.host", host), false)) {
            Assertions.assertEquals(host, new GCPProperties(delegate(io).properties()).serviceHost().get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sdkClientReceivesAnAbsoluteHost(boolean scoped) throws ReflectiveOperationException {
        String bareHost = "storage.europe-west1.rep.googleapis.com";
        try (NativeGcsResolvingFileIO io = resolver(configuration(),
                ImmutableMap.of("gcs.service.host", scoped ? REGIONAL : bareHost), false)) {
            if (scoped) {
                io.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/private/",
                        ImmutableMap.of("gcs.service.host", bareHost))));
            }
            GCSFileIO sdk = Assertions.assertInstanceOf(GCSFileIO.class, delegate(io));
            // Inspect the SDK's final per-path options without fetching ambient credentials.
            Method clientForPath = GCSFileIO.class.getDeclaredMethod("clientForStoragePath", String.class);
            clientForPath.setAccessible(true);
            Object storage = clientForPath.invoke(sdk, LOCATION);
            Method clientProperties = storage.getClass().getDeclaredMethod("gcpProperties");
            clientProperties.setAccessible(true);
            GCPProperties properties = (GCPProperties) clientProperties.invoke(storage);
            Assertions.assertEquals("https://" + bareHost, properties.serviceHost().get());
        }
    }

    @Test
    void explicitVendedTokenRetainsItsSdkEndpoint() {
        String host = "http://127.0.0.1:1";
        Configuration conf = configuration();
        conf.set("fs.gs.proxy.address", "proxy.example.invalid:8080");
        conf.set("fs.gs.requester.pays.mode", "ENABLED");
        try (NativeGcsResolvingFileIO io = resolver(conf,
                ImmutableMap.of("gcs.service.host", host, "gcs.oauth2.token", "fixture-token"), false)) {
            Assertions.assertEquals(host, delegate(io).properties().get("gcs.service.host"));
        }
    }

    @Test
    void tokenlessAdcScopeDoesNotReachTheSdkRefreshScheduler() throws ReflectiveOperationException {
        try (NativeGcsResolvingFileIO io = resolver(configuration(),
                ImmutableMap.of("gcs.oauth2.refresh-credentials-enabled", "false"), false)) {
            io.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/private/",
                    ImmutableMap.of("gcs.oauth2.token-expires-at", "0"))));
            GCSFileIO sdk = Assertions.assertInstanceOf(GCSFileIO.class, delegate(io));
            Field credentials = GCSFileIO.class.getDeclaredField("storageCredentials");
            credentials.setAccessible(true);
            Assertions.assertTrue(((List<?>) credentials.get(sdk)).isEmpty());
        }
    }

    @Test
    void requesterPaysBillsMetadataListingsAndDeletes() throws ReflectiveOperationException {
        AtomicBoolean listed = new AtomicBoolean();
        AtomicBoolean deleted = new AtomicBoolean();
        Storage storage = (Storage) Proxy.newProxyInstance(Storage.class.getClassLoader(),
                new Class<?>[] {Storage.class}, (proxy, method, args) -> {
                    if (method.getName().equals("list")) {
                        Assertions.assertTrue(Arrays.asList((Storage.BlobListOption[]) args[1])
                                .contains(Storage.BlobListOption.userProject("fixture-billing")));
                        listed.set(true);
                        return new PageImpl<>(null, null, ImmutableList.of());
                    }
                    if (method.getName().equals("get")) {
                        Assertions.assertTrue(Arrays.asList((Storage.BlobGetOption[]) args[1])
                                .contains(Storage.BlobGetOption.userProject("fixture-billing")));
                        return null;
                    }
                    if (method.getName().equals("delete")) {
                        Assertions.assertTrue(Arrays.asList((Storage.BlobSourceOption[]) args[1])
                                .contains(Storage.BlobSourceOption.userProject("fixture-billing")));
                        deleted.set(true);
                        return true;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        try (NativeGcsResolvingFileIO io = resolver(configuration(), ImmutableMap.of(), false)) {
            GCSFileIO sdk = installStorage(io, storage);
            Assertions.assertAll(
                    () -> ((SupportsPrefixOperations) sdk).listPrefix(LOCATION).iterator().hasNext(),
                    () -> sdk.deleteFile(LOCATION),
                    () -> Assertions.assertFalse(io.newInputFile(LOCATION).exists()),
                    () -> Assertions.assertFalse(io.newOutputFile(LOCATION).toInputFile().exists()));
        }
        Assertions.assertTrue(listed.get());
        Assertions.assertTrue(deleted.get());
    }

    @Test
    void requesterPaysBillsBulkDeletes() throws Exception {
        AtomicReference<String> request = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                request.set(new String(ByteStreams.toByteArray(exchange.getRequestBody()), StandardCharsets.UTF_8));
                byte[] response = ("--batch_response\r\n"
                        + "Content-Type: application/http\r\n"
                        + "Content-ID: <response-1>\r\n\r\n"
                        + "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n"
                        + "--batch_response--\r\n").getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "multipart/mixed; boundary=batch_response");
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (NativeGcsResolvingFileIO io = resolver(configuration(), ImmutableMap.of(), false)) {
            Storage storage = StorageOptions.newBuilder().setCredentials(NoCredentials.getInstance())
                    .setProjectId("fixture-project").setHost("http://127.0.0.1:" + server.getAddress().getPort())
                    .build().getService();
            installStorage(io, storage);
            io.deleteFiles(ImmutableList.of(LOCATION));
            Assertions.assertNotNull(request.get());
            Assertions.assertTrue(request.get().contains("userProject=fixture-billing"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsImplicitSdkSwitchWithHadoopAuditHeaders() {
        Configuration conf = configuration();
        conf.set("fs.gs.storage.http.headers.X-Goog-Custom-Audit-Job", "fixture-audit-value");
        try (NativeGcsResolvingFileIO io = resolver(conf, ImmutableMap.of(), false)) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class, () -> delegate(io));
            Assertions.assertTrue(error.getMessage().contains("fs.gs.storage.http.headers"));
            Assertions.assertFalse(error.getMessage().contains("fixture-audit-value"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ENABLED", "AUTO", "CUSTOM"})
    void rejectsImplicitSdkSwitchWithRequesterPays(String mode) {
        Configuration conf = configuration();
        conf.set("fs.gs.requester.pays.mode", mode);
        conf.set("fs.gs.requester.pays.project.id", "fixture-project");
        conf.set("fs.gs.requester.pays.buckets", "fixture-bucket");
        try (NativeGcsResolvingFileIO io = resolver(conf, ImmutableMap.of("gcs.channel.read.chunk-size-bytes", "4096"), true)) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class, () -> delegate(io));
            Assertions.assertTrue(error.getMessage().contains("fs.gs.requester.pays.mode"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fs.gs.proxy.address", "google.cloud.proxy.address"})
    void rejectsImplicitSdkSwitchWithConfiguredProxy(String property) {
        Configuration conf = configuration();
        conf.set(property, "proxy.example.invalid:8080");
        try (NativeGcsResolvingFileIO io = resolver(conf, ImmutableMap.of(), false)) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class, () -> delegate(io));
            Assertions.assertTrue(error.getMessage().contains(property));
            Assertions.assertFalse(error.getMessage().contains("proxy.example.invalid"));
        }
    }

    @Test
    void disabledHadoopSettingsAllowSdk() {
        Configuration conf = configuration();
        conf.set("fs.gs.requester.pays.mode", "DISABLED");
        conf.set("fs.gs.requester.pays.project.id", "fixture-project");
        conf.set("google.cloud.proxy.address", "proxy.example.invalid:8080");
        conf.set("fs.gs.proxy.address", "");
        try (NativeGcsResolvingFileIO io = resolver(conf, ImmutableMap.of(), false)) {
            Assertions.assertInstanceOf(GCSFileIO.class, delegate(io));
        }
    }

    @Test
    void hadoopRouteStillSupportsBillingAndProxyWithoutSdkOptions() {
        Configuration conf = configuration();
        conf.set("fs.gs.requester.pays.mode", "ENABLED");
        conf.set("fs.gs.proxy.address", "proxy.example.invalid:8080");
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(conf);
            io.initialize(ImmutableMap.of(CatalogProperties.CATALOG_IMPL, HadoopCatalog.class.getName()));
            Assertions.assertInstanceOf(HadoopFileIO.class, delegate(io));
        }
    }

    private static Configuration encryptedConfiguration() throws Exception {
        return encryptedConfiguration(new byte[32]);
    }

    private static Configuration encryptedConfiguration(byte[] key) throws Exception {
        Configuration conf = configuration();
        conf.set("fs.gs.encryption.algorithm", "AES256");
        conf.set("fs.gs.encryption.key", Base64.getEncoder().encodeToString(key));
        conf.set("fs.gs.encryption.key.hash", Base64.getEncoder().encodeToString(
                MessageDigest.getInstance("SHA-256").digest(key)));
        return conf;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesCustomerKeyForSdkReadsAndWrites(boolean serialized) throws Exception {
        try (NativeGcsResolvingFileIO io = resolver(encryptedConfiguration(), ImmutableMap.of(), serialized)) {
            GCPProperties properties = new GCPProperties(delegate(io).properties());
            Assertions.assertEquals(KEY, properties.decryptionKey().get());
            Assertions.assertEquals(KEY, properties.encryptionKey().get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void usesEffectiveCustomerKeyFromCredentialProvider(boolean hasCleartextFallback, @TempDir Path tempDir)
            throws Exception {
        String keyAlias = "fs.gs.encryption.key";
        String hashAlias = "fs.gs.encryption.key.hash";
        Configuration conf = configuration();
        conf.set("fs.gs.encryption.algorithm", "AES256");
        conf.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH,
                "jceks://file" + tempDir.resolve("credentials.jceks").toUri().getRawPath());
        CredentialProvider provider = CredentialProviderFactory.getProviders(conf).get(0);
        provider.createCredentialEntry(keyAlias, KEY.toCharArray());
        String hash = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(new byte[32]));
        provider.createCredentialEntry(hashAlias, hash.toCharArray());
        provider.flush();
        if (hasCleartextFallback) {
            byte[] staleKey = new byte[32];
            Arrays.fill(staleKey, (byte) 1);
            conf.set(keyAlias, Base64.getEncoder().encodeToString(staleKey));
            conf.set(hashAlias, Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(staleKey)));
        }
        try (NativeGcsResolvingFileIO io = resolver(conf, ImmutableMap.of(), true)) {
            GCPProperties properties = new GCPProperties(delegate(io).properties());
            Assertions.assertEquals(KEY, properties.decryptionKey().get());
            Assertions.assertEquals(KEY, properties.encryptionKey().get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsDecryptionOnlyMetadataWrite(boolean serialized) {
        try (NativeGcsResolvingFileIO io = configuredResolver(configuration(),
                ImmutableMap.of(CatalogProperties.CATALOG_IMPL, JdbcCatalog.class.getName(),
                        "gcs.decryption-key", KEY), serialized)) {
            assertDecryptionOnlyWriteRejected(io);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesExistingSdkWriteRouting(boolean explicitIdentity) {
        Map<String, String> options = new HashMap<>();
        options.put("gcs.decryption-key", KEY);
        if (explicitIdentity) {
            options.put("gcs.oauth2.token", "fixture-token");
        }
        Configuration conf = explicitIdentity ? configuration() : new Configuration(false);
        try (NativeGcsResolvingFileIO io = configuredResolver(conf, options, false)) {
            Assertions.assertEquals(LOCATION, io.newOutputFile(LOCATION).location());
            String next = LOCATION + ".next";
            Assertions.assertEquals(next, io.newOutputFile(next).location());
        }
    }

    private static void assertDecryptionOnlyWriteRejected(NativeGcsResolvingFileIO io) {
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> io.newOutputFile(LOCATION));
        Assertions.assertTrue(error.getMessage().contains("gcs.encryption-key"));
        Assertions.assertTrue(error.getMessage().contains("gcs.decryption-key"));
        Assertions.assertFalse(error.getMessage().contains(KEY));
    }

    private static TableMetadata metadata() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        return TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(),
                "gs://fixture-bucket/private/table", ImmutableMap.of());
    }

    // Model only the metastore pointer. Iceberg writes and reloads the actual metadata through FileIO.
    private static BaseMetastoreTableOperations operations(FileIO files, AtomicReference<String> location) {
        return new BaseMetastoreTableOperations() {
            @Override
            public FileIO io() {
                return files;
            }

            @Override
            protected String tableName() {
                return "fixture";
            }

            @Override
            protected void doCommit(TableMetadata base, TableMetadata metadata) {
                location.set(writeNewMetadataIfRequired(base == null, metadata));
            }

            @Override
            protected void doRefresh() {
                refreshFromMetadataLocation(location.get(), 0);
            }
        };
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void cachedReadScopeRemainsReadable(boolean billed, boolean inheritDifferentWriteKey) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CatalogProperties.CATALOG_IMPL, JdbcCatalog.class.getName());
        if (billed) {
            options.put("gcs.user-project", "fixture-billing");
        }
        AtomicReference<String> location = new AtomicReference<>();
        Storage storage = recordingStorage();
        TableMetadata original = metadata();
        Map<String, String> paired = new HashMap<>(options);
        paired.put("gcs.encryption-key", KEY);
        paired.put("gcs.decryption-key", KEY);
        try (NativeGcsResolvingFileIO writer = configuredResolver(configuration(), paired, false)) {
            installStorage(writer, storage);
            operations(writer, location).commit(null, original);
        }
        byte[] differentKey = new byte[32];
        differentKey[0] = 1;
        Configuration conf = inheritDifferentWriteKey ? encryptedConfiguration(differentKey) : configuration();
        try (NativeGcsResolvingFileIO reader = configuredResolver(conf, options, true)) {
            reader.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/private/",
                    ImmutableMap.of("gcs.decryption-key", KEY))));
            installStorage(reader, storage);
            Assertions.assertEquals(original.uuid(), operations(reader, location).current().uuid());
            AtomicReference<String> second = new AtomicReference<>();
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> operations(reader, second).commit(null, metadata()));
            Assertions.assertTrue(error.getMessage().contains("gcs.encryption-key"));
            Assertions.assertNull(second.get());
            Assertions.assertEquals(original.uuid(), operations(reader, location).current().uuid());
        }
    }

    private static GCSFileIO installStorage(NativeGcsResolvingFileIO io, Storage storage)
            throws ReflectiveOperationException {
        GCSFileIO sdk = Assertions.assertInstanceOf(GCSFileIO.class, delegate(io));
        Field supplier = GCSFileIO.class.getDeclaredField("storageSupplier");
        supplier.setAccessible(true);
        supplier.set(sdk, (SerializableSupplier<Storage>) () -> storage);
        return sdk;
    }

    private static Storage recordingStorage() {
        AtomicReference<BlobId> written = new AtomicReference<>();
        ByteArrayOutputStream object = new ByteArrayOutputStream();
        return (Storage) Proxy.newProxyInstance(Storage.class.getClassLoader(),
                new Class<?>[] {Storage.class}, (proxy, method, args) -> {
                    if (method.getName().equals("reader")) {
                        Assertions.assertTrue(Arrays.asList((Storage.BlobSourceOption[]) args[1])
                                .contains(Storage.BlobSourceOption.decryptionKey(KEY)));
                        Assertions.assertEquals(written.get(), args[0]);
                        ByteBuffer source = ByteBuffer.wrap(object.toByteArray());
                        return Proxy.newProxyInstance(ReadChannel.class.getClassLoader(),
                                new Class<?>[] {ReadChannel.class}, (channel, operation, arguments) -> {
                                    if (operation.getName().equals("read")) {
                                        if (!source.hasRemaining()) {
                                            return -1;
                                        }
                                        ByteBuffer target = (ByteBuffer) arguments[0];
                                        int count = Math.min(target.remaining(), source.remaining());
                                        target.put(source.array(), source.position(), count);
                                        source.position(source.position() + count);
                                        return count;
                                    }
                                    if (operation.getName().equals("seek")) {
                                        source.position(Math.toIntExact((long) arguments[0]));
                                        return null;
                                    }
                                    if (operation.getName().equals("close")) {
                                        return null;
                                    }
                                    throw new UnsupportedOperationException(operation.getName());
                                });
                    }
                    if (method.getName().equals("writer")) {
                        Assertions.assertTrue(Arrays.asList((Storage.BlobWriteOption[]) args[1])
                                .contains(Storage.BlobWriteOption.encryptionKey(KEY)));
                        written.set(((BlobInfo) args[0]).getBlobId());
                        object.reset();
                        return Proxy.newProxyInstance(WriteChannel.class.getClassLoader(),
                                new Class<?>[] {WriteChannel.class}, (channel, operation, arguments) -> {
                                    if (operation.getName().equals("write")) {
                                        ByteBuffer bytes = (ByteBuffer) arguments[0];
                                        byte[] chunk = new byte[bytes.remaining()];
                                        bytes.get(chunk);
                                        object.write(chunk, 0, chunk.length);
                                        return chunk.length;
                                    }
                                    if (operation.getName().equals("close")) {
                                        return null;
                                    }
                                    throw new UnsupportedOperationException(operation.getName());
                                });
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    @ParameterizedTest
    @ValueSource(classes = {JdbcCatalog.class, DorisHiveCatalog.class, HadoopCatalog.class, DorisHadoopCatalog.class})
    void sdkReadAndWriteCarryTheCustomerKey(Class<?> catalog) throws Exception {
        Storage storage = recordingStorage();
        TableMetadata original = metadata();
        AtomicReference<String> location = new AtomicReference<>();
        Map<String, String> options = new HashMap<>();
        options.put(CatalogProperties.CATALOG_IMPL, catalog.getName());
        if (catalog == JdbcCatalog.class) {
            options.put("gcs.user-project", "fixture-billing");
        } else {
            options.put("gcs.encryption-key", KEY);
        }
        try (NativeGcsResolvingFileIO io = configuredResolver(encryptedConfiguration(), options, false)) {
            installStorage(io, storage);
            operations(io, location).commit(null, original);
        }
        // A fresh resolver must supply the same key even without the writer's cached delegate.
        try (NativeGcsResolvingFileIO io = configuredResolver(encryptedConfiguration(), options, true)) {
            installStorage(io, storage);
            Assertions.assertEquals(original.uuid(), operations(io, location).current().uuid());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fs.gs.encryption.algorithm", "fs.gs.encryption.key", "fs.gs.encryption.key.hash"})
    void rejectsUnpreservableCustomerKeySettings(String key) throws Exception {
        Configuration conf = encryptedConfiguration();
        conf.set(key, "invalid-fixture");
        try (NativeGcsResolvingFileIO io = resolver(conf, ImmutableMap.of(), false)) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class, () -> delegate(io));
            Assertions.assertFalse(error.getMessage().contains("invalid-fixture"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fs.gs.encryption.algorithm", "fs.gs.encryption.key", "fs.gs.encryption.key.hash"})
    void rejectsIncompleteCustomerKeySettings(String key) throws Exception {
        Configuration conf = encryptedConfiguration();
        conf.unset(key);
        try (NativeGcsResolvingFileIO io = resolver(conf, ImmutableMap.of(), false)) {
            Assertions.assertThrows(IllegalArgumentException.class, () -> delegate(io));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsSdkKeyThatHadoopCannotUseForCommit(boolean hadoopEncrypted) throws Exception {
        Configuration conf = hadoopEncrypted ? encryptedConfiguration() : configuration();
        byte[] replacementBytes = new byte[32];
        Arrays.fill(replacementBytes, (byte) 1);
        String replacement = Base64.getEncoder().encodeToString(replacementBytes);
        try (NativeGcsResolvingFileIO io = configuredResolver(conf,
                ImmutableMap.of(CatalogProperties.CATALOG_IMPL, HadoopCatalog.class.getName(),
                        "gcs.encryption-key", replacement, "gcs.decryption-key", replacement), false)) {
            Assertions.assertEquals(LOCATION, io.newInputFile(LOCATION).location());
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> io.newOutputFile(LOCATION));
            Assertions.assertTrue(error.getMessage().contains("gcs.encryption-key"));
            Assertions.assertFalse(error.getMessage().contains(replacement));
        }
    }

    @Test
    void replacingScopeClearsCachedWriteFailure() {
        String prefix = "gs://fixture-bucket/private/";
        try (NativeGcsResolvingFileIO io = configuredResolver(configuration(), ImmutableMap.of("gcs.decryption-key", KEY),
                false)) {
            io.setCredentials(ImmutableList.of(StorageCredential.create(prefix, ImmutableMap.of("gcs.encryption-key", "invalid-key"))));
            Assertions.assertEquals(LOCATION, io.newInputFile(LOCATION).location());
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> io.newOutputFile(LOCATION));
            Assertions.assertTrue(error.getMessage().contains("gcs.encryption-key"));
            Assertions.assertFalse(error.getMessage().contains("invalid-key"));
            io.setCredentials(ImmutableList.of(StorageCredential.create(prefix, ImmutableMap.of("gcs.encryption-key", KEY))));
            Assertions.assertEquals(LOCATION, io.newOutputFile(LOCATION).location());
        }
    }

    @Test
    void rejectsInvalidSdkReadKeyBeforeOpeningInput() {
        try (NativeGcsResolvingFileIO io = configuredResolver(configuration(),
                ImmutableMap.of("gcs.decryption-key", "invalid-key"), false)) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> io.newInputFile(LOCATION));
            Assertions.assertTrue(error.getMessage().contains("gcs.decryption-key"));
            Assertions.assertFalse(error.getMessage().contains("invalid-key"));
        }
    }

    @Test
    void permitsMatchingSdkKeyForHadoopCommit() throws Exception {
        try (NativeGcsResolvingFileIO io = configuredResolver(encryptedConfiguration(),
                ImmutableMap.of(CatalogProperties.CATALOG_IMPL, HadoopCatalog.class.getName(), "gcs.encryption-key", KEY),
                false)) {
            Assertions.assertInstanceOf(GCSFileIO.class, delegate(io));
        }
    }

    @Test
    void keepsMatchingExplicitSdkKeys() throws Exception {
        byte[] replacementBytes = new byte[32];
        Arrays.fill(replacementBytes, (byte) 1);
        String replacement = Base64.getEncoder().encodeToString(replacementBytes);
        try (NativeGcsResolvingFileIO io = configuredResolver(encryptedConfiguration(),
                ImmutableMap.of("gcs.encryption-key", replacement, "gcs.decryption-key", replacement), false)) {
            GCPProperties properties = new GCPProperties(delegate(io).properties());
            Assertions.assertEquals(replacement, properties.encryptionKey().get());
            Assertions.assertEquals(replacement, properties.decryptionKey().get());
        }
    }

    @ParameterizedTest
    @ValueSource(classes = {JdbcCatalog.class, DorisHiveCatalog.class, HadoopCatalog.class, DorisHadoopCatalog.class})
    void rejectsUnreadableMetadataBeforeWriting(Class<?> catalog) throws Exception {
        String option = HadoopCatalog.class.isAssignableFrom(catalog) ? "gcs.decryption-key" : "gcs.encryption-key";
        byte[] replacement = new byte[32];
        replacement[0] = 1;
        String key = Base64.getEncoder().encodeToString(replacement);
        try (NativeGcsResolvingFileIO io = configuredResolver(encryptedConfiguration(),
                ImmutableMap.of(CatalogProperties.CATALOG_IMPL, catalog.getName(), option, key), true)) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> io.newOutputFile(LOCATION));
            Assertions.assertTrue(error.getMessage().contains(option));
            Assertions.assertFalse(error.getMessage().contains(key));
            Assertions.assertFalse(error.getMessage().contains(KEY));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"DISABLED", "ENABLED"})
    void rejectsSdkOnlyBillingForHadoopCatalog(String mode) {
        Configuration conf = configuration();
        conf.set("fs.gs.requester.pays.mode", mode);
        try (NativeGcsResolvingFileIO io = configuredResolver(conf,
                ImmutableMap.of(CatalogProperties.CATALOG_IMPL, DorisHadoopCatalog.class.getName()), false)) {
            io.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/",
                    ImmutableMap.of("gcs.user-project", "fixture-billing"))));
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class, () -> delegate(io));
            Assertions.assertThrows(IllegalArgumentException.class, () -> io.ioClass(LOCATION));
            Assertions.assertTrue(error.getMessage().contains("gcs.user-project"));
            Assertions.assertTrue(error.getMessage().contains("fs.gs.requester.pays.mode"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"replace", "close", "reconfigure"})
    void credentialLookupDoesNotBlockOtherPathsOrPublishStaleClients(String operation) throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Configuration slow = new Configuration(configuration()) {
            @Override
            public char[] getPassword(String name) {
                entered.countDown();
                try {
                    Assertions.assertTrue(release.await(15, TimeUnit.SECONDS));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
                return null;
            }
        };
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try (NativeGcsResolvingFileIO io = resolver(slow, ImmutableMap.of(), false)) {
            // Iceberg normally copies Configuration into a plain map. Keep the blocking provider for this test.
            io.serializeConfWith(ignored -> () -> slow);
            String other = "hdfs://fixture/metadata.json";
            FileIO cached = delegate(io, other);
            Future<FileIO> loading = workers.submit(() -> delegate(io));
            try {
                Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
                Assertions.assertSame(cached, workers.submit(() -> delegate(io, other)).get(5, TimeUnit.SECONDS));
                if ("close".equals(operation)) {
                    workers.submit(io::close).get(5, TimeUnit.SECONDS);
                } else if ("reconfigure".equals(operation)) {
                    Configuration updated = encryptedConfiguration();
                    workers.submit(() -> io.setConf(updated)).get(5, TimeUnit.SECONDS);
                } else {
                    StorageCredential replacement = StorageCredential.create("gs://fixture-bucket/",
                            ImmutableMap.of("gcs.oauth2.token", "fixture-token"));
                    workers.submit(() -> io.setCredentials(ImmutableList.of(replacement))).get(5, TimeUnit.SECONDS);
                }
            } finally {
                release.countDown();
            }
            if ("close".equals(operation)) {
                ExecutionException error = Assertions.assertThrows(ExecutionException.class,
                        () -> loading.get(5, TimeUnit.SECONDS));
                Assertions.assertInstanceOf(IllegalStateException.class, error.getCause());
            } else {
                FileIO current = loading.get(5, TimeUnit.SECONDS);
                if ("reconfigure".equals(operation)) {
                    Assertions.assertEquals(KEY, current.properties().get("gcs.encryption-key"));
                } else {
                    Assertions.assertEquals("fixture-token", current.properties().get("gcs.oauth2.token"));
                }
                Assertions.assertSame(current, delegate(io));
            }
        } finally {
            workers.shutdownNow();
            Assertions.assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
