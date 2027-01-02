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

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.IcebergBuild;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestListFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.encryption.BaseEncryptedKey;
import org.apache.iceberg.encryption.EncryptedKey;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.encryption.StandardEncryptionManager;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadTableResponseParser;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.JsonUtil;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.services.kms.model.KmsException;

/** Test-only reference reader and fixture generator. Never install this class in a Doris plugin. */
public final class IcebergEncryptionFixture {
    private static final String DB = "iceberg_encryption_metadata_db";
    private static final String REST_DB = "iceberg_encryption_rest_db";
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    private static final String WAREHOUSE = "s3://iceberg-encryption/warehouse";
    private final String hms;
    private final String kms;
    private final String s3;
    private final String keyId;
    private final String sparkClasspath;
    private final software.amazon.awssdk.services.kms.KmsClient kmsInspector;
    private final AtomicBoolean decryptDenied = new AtomicBoolean();
    private final AtomicLong decryptRequests = new AtomicLong();
    private record KmsFault(String mode, int delayMillis, int remaining) {
    }

    private final AtomicReference<KmsFault> kmsFault = new AtomicReference<>(new KmsFault("throttle", 0, 0));
    private final AtomicLong kmsInjectedFailures = new AtomicLong();
    private final AtomicLong kmsDelayedRequests = new AtomicLong();
    private final AtomicLong restNotModifiedResponses = new AtomicLong();
    private final AtomicLong restEncryptedNotModifiedResponses = new AtomicLong();
    private final AtomicLong restEncryptedDvNotModifiedResponses = new AtomicLong();

    private IcebergEncryptionFixture(String[] args) throws IOException {
        hms = args[0];
        kms = args[1];
        s3 = args[2];
        sparkClasspath = args[4];
        Properties state = new Properties();
        try (InputStream input = Files.newInputStream(Path.of(args[3]))) {
            state.load(input);
        }
        keyId = state.getProperty("key-id");
        kmsInspector = software.amazon.awssdk.services.kms.KmsClient.builder()
                .endpointOverride(java.net.URI.create(kms)).region(software.amazon.awssdk.regions.Region.US_EAST_1)
                .credentialsProvider(new FixtureCredentials())
                .overrideConfiguration(config -> config.apiCallTimeout(java.time.Duration.ofSeconds(15))).build();
        check("1.12.0".equals(IcebergBuild.version()), "Fixture must use Iceberg 1.12.0");
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 5) {
            throw new IllegalArgumentException("Expected HMS URI, KMS endpoint, S3 endpoint, test key state and Spark classpath");
        }
        IcebergEncryptionFixture fixture = new IcebergEncryptionFixture(args);
        HttpServer server = HttpServer.create(new InetSocketAddress(8181), 0);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        server.setExecutor(executor);
        server.createContext("/health", request -> reply(request, 200, "{\"ready\":true}"));
        server.createContext("/reset", request -> {
            try {
                check("POST".equals(request.getRequestMethod()), "POST required");
                fixture.reset();
                reply(request, 200, "{\"created\":true}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Fixture creation failed\"}");
            }
        });
        server.createContext("/verify", request -> {
            try {
                reply(request, 200, fixture.verify());
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Fixture verification failed\"}");
            }
        });
        server.createContext("/objects/state", request -> {
            try {
                check("GET".equals(request.getRequestMethod()), "GET required");
                reply(request, 200, fixture.encryptedObjectsState());
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Encrypted fixture object inventory failed\"}");
            }
        });
        server.createContext("/metadata/verify", request -> {
            try {
                reply(request, 200, fixture.verifyMetadataTables());
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Metadata-table reference verification failed\"}");
            }
        });
        server.createContext("/v4/reset", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties()); S3FileIO cleanup = new S3FileIO()) {
                check("POST".equals(request.getRequestMethod()), "POST required");
                cleanup.initialize(fixture.properties());
                IcebergV4Fixture.reset(catalog, cleanup);
                reply(request, 200, "{\"created\":true}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"V4 fixture creation failed\"}");
            }
        });
        server.createContext("/encrypted-dv/reset", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties()); S3FileIO cleanup = new S3FileIO()) {
                check("POST".equals(request.getRequestMethod()), "POST required");
                cleanup.initialize(fixture.properties());
                EncryptedDvFixture.reset(catalog, cleanup, fixture.keyId);
                reply(request, 200, "{\"created\":true}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Encrypted DV fixture creation failed\"}");
            }
        });
        server.createContext("/mixed-lazy-count/reset", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties()); S3FileIO cleanup = new S3FileIO()) {
                check("POST".equals(request.getRequestMethod()), "POST required");
                cleanup.initialize(fixture.properties());
                NativeDeleteFixture.resetMixedLazyCounts(catalog, cleanup, fixture.keyId);
                reply(request, 200, "{\"created\":true}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Mixed lazy COUNT fixture creation failed\"}");
            }
        });
        server.createContext("/mixed-lazy-count/verify", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties())) {
                reply(request, 200, NativeDeleteFixture.verifyMixedLazyCounts(catalog));
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Mixed lazy COUNT fixture verification failed\"}");
            }
        });
        server.createContext("/pme-variants/reset", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties()); S3FileIO cleanup = new S3FileIO()) {
                check("POST".equals(request.getRequestMethod()), "POST required");
                cleanup.initialize(fixture.properties());
                PmeVariantsFixture.reset(catalog, cleanup, fixture.keyId, fixture.properties());
                reply(request, 200, "{\"created\":true}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"PME variants fixture creation failed\"}");
            }
        });
        server.createContext("/pme-variants/verify", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties())) {
                reply(request, 200, PmeVariantsFixture.verify(catalog, fixture.properties()));
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"PME variants fixture verification failed\"}");
            }
        });
        server.createContext("/pme-evolution/reset", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties()); S3FileIO cleanup = new S3FileIO()) {
                check("POST".equals(request.getRequestMethod()), "POST required");
                cleanup.initialize(fixture.properties());
                PmeEvolutionFixture.reset(catalog, cleanup, fixture.keyId);
                reply(request, 200, "{\"created\":true}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"PME evolution fixture creation failed\"}");
            }
        });
        server.createContext("/pme-evolution/verify", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties())) {
                reply(request, 200, PmeEvolutionFixture.verify(catalog));
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"PME evolution fixture verification failed\"}");
            }
        });
        server.createContext("/kms-rotation/reset", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties()); S3FileIO cleanup = new S3FileIO()) {
                check("POST".equals(request.getRequestMethod()), "POST required");
                cleanup.initialize(fixture.properties());
                KmsRotationFixture.reset(catalog, cleanup, fixture.properties());
                reply(request, 200, "{\"created\":true}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"KMS rotation fixture creation failed\"}");
            }
        });
        server.createContext("/kms-rotation/verify", request -> {
            String endpoint = "http://127.0.0.1:8181/kms/runtime";
            Map<String, String> properties = fixture.properties();
            properties.put("kms.endpoint", endpoint);
            try (HiveCatalog catalog = fixture.catalog(properties)) {
                reply(request, 200, KmsRotationFixture.verify(catalog, endpoint));
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"KMS rotation fixture verification failed\"}");
            }
        });
        server.createContext("/encrypted-dv/verify", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties())) {
                reply(request, 200, EncryptedDvFixture.verify(catalog));
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Encrypted DV fixture verification failed\"}");
            }
        });
        server.createContext("/encrypted-avro/reset", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties()); S3FileIO cleanup = new S3FileIO()) {
                check("POST".equals(request.getRequestMethod()), "POST required");
                cleanup.initialize(fixture.properties());
                EncryptedAvroFixture.reset(catalog, cleanup, fixture.keyId);
                reply(request, 200, "{\"created\":true}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Encrypted Avro fixture creation failed\"}");
            }
        });
        server.createContext("/encrypted-avro/verify", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties())) {
                reply(request, 200, EncryptedAvroFixture.verify(catalog));
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Encrypted Avro fixture verification failed\"}");
            }
        });
        server.createContext("/native-deletes/reset", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties()); S3FileIO cleanup = new S3FileIO()) {
                check("POST".equals(request.getRequestMethod()), "POST required");
                cleanup.initialize(fixture.properties());
                NativeDeleteFixture.reset(catalog, cleanup, fixture.keyId);
                reply(request, 200, "{\"created\":true}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Native delete fixture creation failed\"}");
            }
        });
        server.createContext("/native-deletes/verify", request -> {
            try (HiveCatalog catalog = fixture.catalog(fixture.properties())) {
                reply(request, 200, NativeDeleteFixture.verify(catalog));
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Native delete fixture verification failed\"}");
            }
        });
        server.createContext("/rest/reset", request -> {
            try {
                check("POST".equals(request.getRequestMethod()), "POST required");
                fixture.reset(REST_DB, WAREHOUSE + "/rest");
                reply(request, 200, "{\"created\":true}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"REST encryption fixture creation failed\"}");
            }
        });
        server.createContext("/rest/verify", request -> {
            try {
                reply(request, 200, fixture.verifyRest());
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"REST encryption fixture verification failed\"}");
            }
        });
        server.createContext("/rest/v1/", fixture::restRequest);
        server.createContext("/rest/access", fixture::restRequest);
        server.createContext("/benchmark/reset", request -> {
            try {
                check("POST".equals(request.getRequestMethod()), "POST required");
                int files = benchmarkFiles(request);
                fixture.resetBenchmark(files);
                reply(request, 200, "{\"created\":true,\"rows\":1048576,\"files\":" + files + "}");
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Benchmark fixture creation failed\"}");
            }
        });
        server.createContext("/benchmark/verify", request -> {
            try {
                reply(request, 200, fixture.verifyBenchmark(benchmarkFiles(request)));
            } catch (Exception | LinkageError e) {
                e.printStackTrace(System.err);
                reply(request, 500, "{\"error\":\"Benchmark fixture verification failed\"}");
            }
        });
        // Keep the Doris catalog and endpoint unchanged while revoking access after cache warmup.
        server.createContext("/kms/runtime", fixture::proxyKms);
        server.createContext("/kms/fault", request -> {
            String[] path = request.getRequestURI().getPath().split("/");
            if ("POST".equals(request.getRequestMethod())) {
                try {
                    if (path.length == 4 && path[3].equals("clear")) {
                        fixture.kmsFault.set(new KmsFault("throttle", 0, 0));
                    } else {
                        check(path.length == 6 && List.of("throttle", "internal", "credentials").contains(path[3]),
                                "Invalid fixture KMS fault mode");
                        int failures = Integer.parseInt(path[4]);
                        int delay = Integer.parseInt(path[5]);
                        check(failures >= 0 && failures <= 10000 && delay >= 0 && delay <= 10000,
                                "Fixture KMS fault bounds exceeded");
                        fixture.kmsFault.set(new KmsFault(path[3], delay, failures));
                    }
                } catch (IllegalArgumentException | IllegalStateException malformed) {
                    reply(request, 400, "{\"error\":\"Invalid fixture KMS fault configuration\"}");
                    return;
                }
            } else if (!"GET".equals(request.getRequestMethod())) {
                reply(request, 400, "{\"error\":\"Expected GET or POST\"}");
                return;
            }
            reply(request, 200, "{\"injectedFailures\":" + fixture.kmsInjectedFailures.get()
                    + ",\"delayedRequests\":" + fixture.kmsDelayedRequests.get()
                    + ",\"remaining\":" + fixture.kmsFault.get().remaining() + "}");
        });
        server.createContext("/kms/access", request -> {
            String path = request.getRequestURI().getPath();
            if ("POST".equals(request.getRequestMethod()) && path.endsWith("/deny")) {
                fixture.decryptDenied.set(true);
            } else if ("POST".equals(request.getRequestMethod()) && path.endsWith("/allow")) {
                fixture.decryptDenied.set(false);
            } else if (!"GET".equals(request.getRequestMethod())) {
                reply(request, 400, "{\"error\":\"Expected GET or an access-control POST\"}");
                return;
            }
            reply(request, 200, "{\"denied\":" + fixture.decryptDenied.get()
                    + ",\"decryptRequests\":" + fixture.decryptRequests.get() + "}");
        });
        // These AWS protocol errors isolate credentials/authorization from storage access and KMS availability.
        server.createContext("/kms/credentials", request -> reply(request, 400,
                "{\"__type\":\"UnrecognizedClientException\",\"message\":\"Invalid fixture credentials\"}"));
        server.createContext("/kms/denied", request -> reply(request, 403,
                "{\"__type\":\"AccessDeniedException\",\"message\":\"Fixture principal has no decrypt permission\"}"));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(0);
            executor.shutdownNow();
            fixture.kmsInspector.close();
        }));
        server.start();
        System.out.println("Iceberg 1.12.0 encrypted metadata fixture ready");
    }

    private void proxyKms(HttpExchange request) throws IOException {
        String target = request.getRequestHeaders().getFirst("X-Amz-Target");
        if (target != null && target.endsWith(".Decrypt")) {
            decryptRequests.incrementAndGet();
            if (decryptDenied.get()) {
                reply(request, 403, "{\"__type\":\"AccessDeniedException\","
                        + "\"message\":\"Fixture decrypt permission revoked\"}");
                return;
            }
            // One immutable snapshot prevents concurrent requests from mixing modes and budgets.
            KmsFault fault = kmsFault.getAndUpdate(value -> value.remaining() > 0
                    ? new KmsFault(value.mode(), value.delayMillis(), value.remaining() - 1) : value);
            // Exhausted faults must not keep delaying successful retries or later queries.
            if (fault.remaining() > 0 && fault.delayMillis() > 0) {
                kmsDelayedRequests.incrementAndGet();
                try {
                    Thread.sleep(fault.delayMillis());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Fixture KMS delay interrupted", interrupted);
                }
            }
            if (fault.remaining() > 0) {
                kmsInjectedFailures.incrementAndGet();
                String mode = fault.mode();
                String type = mode.equals("internal") ? "KMSInternalException"
                        : mode.equals("credentials") ? "UnrecognizedClientException" : "ThrottlingException";
                reply(request, mode.equals("internal") ? 500 : 400,
                        "{\"__type\":\"" + type + "\",\"message\":\"Fixture KMS temporary failure\"}");
                return;
            }
        }
        HttpURLConnection upstream = (HttpURLConnection) new URL(kms).openConnection();
        upstream.setRequestMethod("POST");
        upstream.setConnectTimeout(5000);
        upstream.setReadTimeout(15000);
        upstream.setDoOutput(true);
        upstream.setRequestProperty("Content-Type", "application/x-amz-json-1.1");
        if (target != null) {
            upstream.setRequestProperty("X-Amz-Target", target);
        }
        // Moto uses the signing scope to choose its service and region. It does not validate
        // signatures; this test proxy is not an AWS forwarding or credential-provisioning service.
        for (String name : List.of("Authorization", "X-Amz-Date", "X-Amz-Security-Token")) {
            String value = request.getRequestHeaders().getFirst(name);
            if (value != null) {
                upstream.setRequestProperty(name, value);
            }
        }
        try {
            byte[] body = request.getRequestBody().readNBytes(1_048_577);
            check(body.length <= 1_048_576, "Fixture KMS request is too large");
            try (java.io.OutputStream output = upstream.getOutputStream()) {
                output.write(body);
            }
            int status = upstream.getResponseCode();
            try (InputStream response = status >= 400 ? upstream.getErrorStream() : upstream.getInputStream()) {
                byte[] bytes = response.readNBytes(1_048_577);
                check(bytes.length <= 1_048_576, "Fixture KMS response is too large");
                if (status == 200 && target != null && target.endsWith(".Decrypt")) {
                    // Moto ignores disabled keys and Decrypt.KeyId. Enforce those two AWS protocol
                    // conditions explicitly so rotation/revocation tests cannot pass on stale wraps.
                    var result = JsonUtil.mapper().readTree(bytes);
                    String actualId = result.path("KeyId").asText();
                    var actual = kmsInspector.describeKey(builder -> builder.keyId(actualId)).keyMetadata();
                    if (!Boolean.TRUE.equals(actual.enabled())) {
                        reply(request, 400, "{\"__type\":\"DisabledException\","
                                + "\"message\":\"Fixture wrapping key is disabled\"}");
                        return;
                    }
                    String requestedId = JsonUtil.mapper().readTree(body).path("KeyId").asText();
                    if (!requestedId.isEmpty() && !kmsInspector.describeKey(builder -> builder.keyId(requestedId))
                            .keyMetadata().arn().equals(actual.arn())) {
                        reply(request, 400, "{\"__type\":\"IncorrectKeyException\","
                                + "\"message\":\"Fixture ciphertext belongs to a different wrapping key\"}");
                        return;
                    }
                }
                reply(request, status, new String(bytes, StandardCharsets.UTF_8));
            }
        } finally {
            upstream.disconnect();
        }
    }

    private Map<String, String> properties() {
        Map<String, String> properties = new HashMap<>();
        properties.put(CatalogProperties.URI, hms);
        properties.put(CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE);
        properties.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO");
        properties.put(CatalogProperties.ENCRYPTION_KMS_TYPE, "aws");
        properties.put("kms.endpoint", kms);
        properties.put("s3.endpoint", s3);
        properties.put("s3.path-style-access", "true");
        properties.put("client.region", "us-east-1");
        properties.put("http-client.type", "apache");
        properties.put("http-client.apache.connection-timeout-ms", "5000");
        properties.put("http-client.apache.socket-timeout-ms", "15000");
        properties.put("client.credentials-provider", FixtureCredentials.class.getName());
        properties.put("io.manifest.cache-enabled", "false");
        return properties;
    }

    private HiveCatalog catalog(Map<String, String> properties) {
        HiveCatalog catalog = new HiveCatalog();
        Configuration conf = new Configuration();
        conf.set("hive.metastore.client.socket.timeout", "15s");
        catalog.setConf(conf);
        catalog.initialize("encryption_fixture", properties);
        return catalog;
    }

    private synchronized void reset() throws Exception {
        reset(DB, WAREHOUSE);
    }

    private String encryptedObjectsState() throws Exception {
        String prefix = WAREHOUSE + "/encrypted_v3/";
        try (S3FileIO io = new S3FileIO(); HiveCatalog catalog = catalog(properties())) {
            io.initialize(properties());
            List<org.apache.iceberg.io.FileInfo> files = new ArrayList<>();
            for (org.apache.iceberg.io.FileInfo file : io.listPrefix(prefix)) {
                check(files.size() < 1024 && file.size() <= (16L << 20), "Fixture inventory bounds exceeded");
                files.add(file);
            }
            files.sort(java.util.Comparator.comparing(org.apache.iceberg.io.FileInfo::location));
            java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
            long bytes = 0;
            for (org.apache.iceberg.io.FileInfo file : files) {
                digest.update(file.location().getBytes(StandardCharsets.UTF_8));
                try (InputStream input = io.newInputFile(file.location()).newStream()) {
                    byte[] buffer = new byte[65536];
                    int read;
                    while ((read = input.read(buffer)) != -1) {
                        bytes += read;
                        check(bytes <= (32L << 20), "Fixture inventory bytes exceeded");
                        digest.update(buffer, 0, read);
                    }
                }
            }
            long snapshot = catalog.loadTable(TableIdentifier.of(DB, "encrypted_v3"))
                    .currentSnapshot().snapshotId();
            return "{\"objects\":" + files.size() + ",\"snapshotId\":" + snapshot
                    + ",\"digest\":\"" + java.util.HexFormat.of().formatHex(digest.digest()) + "\"}";
        }
    }

    private String verifyMetadataTables() throws Exception {
        try (HiveCatalog catalog = catalog(properties())) {
            return JsonUtil.generate(json -> {
                json.writeStartObject();
                json.writeArrayFieldStart("tables");
                for (TableIdentifier id : List.of(TableIdentifier.of(DB, "encrypted_v3"),
                        TableIdentifier.of(EncryptedDvFixture.DB, "encrypted_v4"))) {
                    Table table = catalog.loadTable(id);
                    try (org.apache.iceberg.io.FileIO ignored = table.io()) {
                        json.writeStartObject();
                        json.writeStringField("database", id.namespace().toString());
                        json.writeStringField("name", id.name());
                        json.writeObjectFieldStart("rows");
                        for (org.apache.iceberg.MetadataTableType type : org.apache.iceberg.MetadataTableType.values()) {
                            if (type == org.apache.iceberg.MetadataTableType.POSITION_DELETES) {
                                continue;
                            }
                            Table metadata = org.apache.iceberg.MetadataTableUtils.createMetadataTableInstance(table, type);
                            long count = 0;
                            try (CloseableIterable<FileScanTask> tasks = metadata.newScan().planFiles()) {
                                for (FileScanTask task : tasks) {
                                    try (CloseableIterable<org.apache.iceberg.StructLike> rows = task.asDataTask().rows()) {
                                        for (org.apache.iceberg.StructLike ignoredRow : rows) {
                                            check(++count <= 1_000_000, "Metadata reference row limit exceeded");
                                        }
                                    }
                                }
                            }
                            json.writeNumberField(type.name().toLowerCase(java.util.Locale.ROOT), count);
                        }
                        json.writeEndObject();
                        json.writeEndObject();
                    }
                }
                json.writeEndArray();
                json.writeEndObject();
            }, false);
        }
    }

    private synchronized void reset(String db, String warehouse) throws Exception {
        try (HiveCatalog catalog = catalog(properties()); S3FileIO cleanup = new S3FileIO()) {
            cleanup.initialize(properties());
            Namespace namespace = Namespace.of(db);
            if (!catalog.namespaceExists(namespace)) {
                catalog.createNamespace(namespace, Map.of("location", "file:/tmp/" + db));
            }
            for (String name : List.of("encrypted_v3", "plain_v3")) {
                TableIdentifier id = TableIdentifier.of(db, name);
                // HMS survives stop/up while Moto loses its keys. Purging via old encrypted
                // manifests would fail after dropping the HMS entry, leaking the old objects.
                // Only these dedicated fixture locations may be cleaned without reading manifests.
                catalog.dropTable(id, false);
                String location = warehouse + "/" + name;
                cleanup.deletePrefix(location + "/");
                check(!cleanup.listPrefix(location + "/").iterator().hasNext(), "Fixture cleanup is incomplete");
                Map<String, String> tableProperties = new HashMap<>();
                tableProperties.put(TableProperties.FORMAT_VERSION, "3");
                if (name.equals("encrypted_v3")) {
                    tableProperties.put(TableProperties.ENCRYPTION_TABLE_KEY, keyId);
                    // Reach the encryption write fence instead of the independent copy-on-write rejection.
                    tableProperties.put(TableProperties.DELETE_MODE, "merge-on-read");
                    tableProperties.put(TableProperties.UPDATE_MODE, "merge-on-read");
                    tableProperties.put(TableProperties.MERGE_MODE, "merge-on-read");
                }
                Table table = catalog.buildTable(id, SCHEMA).withLocation(location)
                        .withProperties(tableProperties).create();
                append(table, 1, 2);
                append(table, 3, 4);
            }
        }
    }

    private static void append(Table table, int first, int last) throws Exception {
        String path = table.location() + "/data/" + java.util.UUID.randomUUID() + ".parquet";
        EncryptedOutputFile output = table.encryption().encrypt(table.io().newOutputFile(path));
        DataWriter<Record> writer = Parquet.writeData(output).forTable(table)
                .withKeyMetadata(output.keyMetadata()).createWriterFunc(GenericParquetWriter::create).build();
        try (DataWriter<Record> closeable = writer) {
            for (int id = first; id <= last; id++) {
                GenericRecord record = GenericRecord.create(SCHEMA);
                record.setField("id", id);
                closeable.write(record);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static int benchmarkFiles(HttpExchange request) {
        String query = request.getRequestURI().getRawQuery();
        // Two fixed shapes bound fixture work while keeping many-file acceptance independent of the P0 sample.
        check(query == null || query.equals("files=4") || query.equals("files=64"),
                "Benchmark supports files=4 or files=64");
        return "files=64".equals(query) ? 64 : 4;
    }

    private static String benchmarkName(boolean encrypted, int files) {
        return (files == 4 ? "benchmark_" : "benchmark_many_") + (encrypted ? "encrypted" : "plain") + "_v3";
    }

    private synchronized void resetBenchmark(int files) throws Exception {
        try (HiveCatalog catalog = catalog(properties()); S3FileIO cleanup = new S3FileIO()) {
            cleanup.initialize(properties());
            Namespace namespace = Namespace.of(DB);
            if (!catalog.namespaceExists(namespace)) {
                catalog.createNamespace(namespace, Map.of("location", "file:/tmp/" + DB));
            }
            for (boolean encrypted : List.of(false, true)) {
                String name = benchmarkName(encrypted, files);
                TableIdentifier id = TableIdentifier.of(DB, name);
                catalog.dropTable(id, false);
                String location = WAREHOUSE + "/" + name;
                cleanup.deletePrefix(location + "/");
                Map<String, String> tableProperties = new HashMap<>();
                tableProperties.put(TableProperties.FORMAT_VERSION, "3");
                tableProperties.put(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "65536");
                tableProperties.put(TableProperties.PARQUET_COMPRESSION, "zstd");
                tableProperties.put("write.parquet.bloom-filter-enabled.column.id", "true");
                if (encrypted) {
                    tableProperties.put(TableProperties.ENCRYPTION_TABLE_KEY, keyId);
                }
                Table table = catalog.buildTable(id, SCHEMA).withLocation(location)
                        .withProperties(tableProperties).create();
                // Identical row boundaries and writer settings keep the plaintext comparison meaningful.
                int rowsPerFile = 1048576 / files;
                for (int file = 0; file < files; file++) {
                    append(table, file * rowsPerFile + 1, (file + 1) * rowsPerFile);
                }
            }
        }
    }

    private synchronized String verifyBenchmark(int expectedFiles) throws Exception {
        try (HiveCatalog catalog = catalog(properties())) {
            for (boolean encrypted : List.of(false, true)) {
                String name = benchmarkName(encrypted, expectedFiles);
                Table table = catalog.loadTable(TableIdentifier.of(DB, name));
                long count = 0;
                long sum = 0;
                try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
                    for (Record row : rows) {
                        count++;
                        sum += (Integer) row.getField("id");
                    }
                }
                check(count == 1048576 && sum == 549756338176L, "Benchmark reference rows differ");
                int files = 0;
                Set<String> keys = new HashSet<>();
                try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
                    for (FileScanTask task : tasks) {
                        files++;
                        ByteBuffer key = task.file().keyMetadata();
                        if (key != null) {
                            keys.add(Base64.getEncoder().encodeToString(ByteBuffers.toByteArray(key)));
                        }
                    }
                }
                check(files == expectedFiles, "Benchmark physical file count differs");
                check(keys.size() == (encrypted ? expectedFiles : 0),
                        "Benchmark file key independence differs");
            }
            return "{\"rows\":1048576,\"sum\":549756338176,\"files\":" + expectedFiles
                    + ",\"independentFileKeys\":true}";
        }
    }

    private synchronized String verify() throws Exception {
        try (HiveCatalog catalog = catalog(properties())) {
            Table table = catalog.loadTable(TableIdentifier.of(DB, "encrypted_v3"));
            TableMetadata metadata = ((HasTableOperations) table).operations().current();
            check(metadata.formatVersion() == 3, "Encrypted fixture must be v3");
            check(!metadata.encryptionKeys().isEmpty(), "Encrypted table key chain is absent");
            List<List<Integer>> snapshots = new ArrayList<>();
            List<Long> snapshotIds = new ArrayList<>();
            for (Snapshot snapshot : table.snapshots()) {
                check(snapshot.keyId() != null, "Manifest list key ID is absent");
                for (ManifestFile manifest : snapshot.allManifests(table.io())) {
                    check(manifest.keyMetadata() != null, "Manifest encryption metadata is absent");
                }
                snapshots.add(rows(table, snapshot.snapshotId()));
                snapshotIds.add(snapshot.snapshotId());
            }
            check(snapshots.equals(List.of(List.of(1, 2), List.of(1, 2, 3, 4))), "Historical reference rows differ");
            Set<String> keys = new HashSet<>();
            try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
                for (FileScanTask task : tasks) {
                    DataFile file = task.file();
                    check(file.keyMetadata() != null, "Data file key metadata is absent");
                    keys.add(Base64.getEncoder().encodeToString(ByteBuffers.toByteArray(file.keyMetadata())));
                    try (InputStream input = table.io().newInputFile(file.location()).newStream()) {
                        check(Arrays.equals(input.readNBytes(4), "PARE".getBytes(StandardCharsets.US_ASCII)),
                                "Data file is not native encrypted Parquet");
                    }
                }
            }
            check(keys.size() == 2, "Data files must have independent key metadata");
            check(rows(catalog.loadTable(TableIdentifier.of(DB, "plain_v3")), null)
                    .equals(List.of(1, 2, 3, 4)), "Plaintext reference rows differ");
            verifySpark(table);
            verifyMissingKms();
            verifyKmsError("credentials", "UnrecognizedClientException");
            verifyKmsError("denied", "AccessDeniedException");
            verifyWrongKey(table, metadata);
            return "{\"sdkVersion\":\"1.12.0\",\"formatVersion\":3,\"snapshots\":[[1,2],[1,2,3,4]],"
                    + "\"snapshotIds\":" + snapshotIds + ","
                    + "\"sparkSnapshots\":[[1,2],[1,2,3,4]],\"fileKeys\":2,"
                    + "\"encryptedManifests\":true,\"encryptedManifestLists\":true,"
                    + "\"missingKms\":\"REJECTED\",\"wrongCredentials\":\"REJECTED\","
                    + "\"denied\":\"REJECTED\",\"wrongKey\":\"REJECTED\"}";
        }
    }

    private void restRequest(HttpExchange request) throws IOException {
        String path = request.getRequestURI().getPath();
        try {
            check("GET".equals(request.getRequestMethod()) || "HEAD".equals(request.getRequestMethod()),
                    "Read-only REST fixture");
            if (path.equals("/rest/access")) {
                reply(request, 200, JsonUtil.mapper().writeValueAsString(
                        Map.of("notModifiedResponses", restNotModifiedResponses.get(),
                                "encryptedNotModifiedResponses", restEncryptedNotModifiedResponses.get(),
                                "encryptedDvNotModifiedResponses", restEncryptedDvNotModifiedResponses.get())));
                return;
            }
            if (path.equals("/rest/v1/config")) {
                reply(request, 200, "{\"defaults\":{\"scan-planning-mode\":\"client\"},\"overrides\":{}}");
                return;
            }
            if (path.equals("/rest/v1/namespaces")) {
                reply(request, 200, JsonUtil.mapper().writeValueAsString(Map.of("namespaces",
                        List.of(List.of(REST_DB), List.of(DB), List.of(IcebergV4Fixture.DB), List.of(NativeDeleteFixture.DB),
                                List.of(EncryptedDvFixture.DB), List.of(EncryptedAvroFixture.DB), List.of(PmeVariantsFixture.DB),
                                List.of(PmeEvolutionFixture.DB), List.of(KmsRotationFixture.DB)))));
                return;
            }
            // Both catalog entry points must read the same physical data/delete files and independent keys.
            for (String database : List.of(REST_DB, DB, IcebergV4Fixture.DB, NativeDeleteFixture.DB, EncryptedDvFixture.DB, EncryptedAvroFixture.DB,
                    PmeVariantsFixture.DB, PmeEvolutionFixture.DB, KmsRotationFixture.DB)) {
                String namespace = "/rest/v1/namespaces/" + database;
                if (path.equals(namespace)) {
                    reply(request, 200, JsonUtil.mapper().writeValueAsString(
                            Map.of("namespace", List.of(database), "properties", Map.of())));
                    return;
                }
                if (path.equals(namespace + "/tables")) {
                    try (HiveCatalog catalog = catalog(properties())) {
                        List<Object> identifiers = new ArrayList<>();
                        for (TableIdentifier table : catalog.listTables(Namespace.of(database))) {
                            identifiers.add(Map.of("namespace", List.of(database), "name", table.name()));
                        }
                        reply(request, 200, JsonUtil.mapper().writeValueAsString(Map.of("identifiers", identifiers)));
                    }
                    return;
                }
                String prefix = namespace + "/tables/";
                if (path.startsWith(prefix) && path.length() > prefix.length()
                        && path.indexOf('/', prefix.length()) < 0) {
                    try (HiveCatalog catalog = catalog(properties())) {
                        Table table = catalog.loadTable(TableIdentifier.of(database, path.substring(prefix.length())));
                        // Keep REST metadata authoritative rather than reopening metadata.json in the client.
                        try (org.apache.iceberg.io.FileIO io = table.io()) {
                            TableMetadata metadata = ((HasTableOperations) table).operations().current();
                            String body = LoadTableResponseParser.toJson(LoadTableResponse.builder()
                                    .withTableMetadata(metadata).build());
                            String etag = "\"" + java.util.UUID.nameUUIDFromBytes(
                                    body.getBytes(StandardCharsets.UTF_8)) + "\"";
                            request.getResponseHeaders().set("ETag", etag);
                            if (etag.equals(request.getRequestHeaders().getFirst("If-None-Match"))) {
                                restNotModifiedResponses.incrementAndGet();
                                if (metadata.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY)
                                        || !metadata.encryptionKeys().isEmpty()) {
                                    restEncryptedNotModifiedResponses.incrementAndGet();
                                    if (EncryptedDvFixture.DB.equals(database)
                                            && "encrypted_v4".equals(path.substring(prefix.length()))) {
                                        restEncryptedDvNotModifiedResponses.incrementAndGet();
                                    }
                                }
                                request.sendResponseHeaders(304, -1);
                                request.close();
                            } else {
                                reply(request, 200, body);
                            }
                        }
                    }
                    return;
                }
            }
            reply(request, 404, "{\"error\":{\"message\":\"Unknown fixture table\","
                    + "\"type\":\"NoSuchTableException\",\"code\":404}}");
        } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException
                | org.apache.iceberg.exceptions.NoSuchTableException missing) {
            reply(request, 404, "{\"error\":{\"message\":\"Unknown fixture table\","
                    + "\"type\":\"NoSuchTableException\",\"code\":404}}");
        } catch (Exception | LinkageError e) {
            e.printStackTrace(System.err);
            reply(request, 500, "{\"error\":{\"message\":\"REST fixture request failed\","
                    + "\"type\":\"RuntimeException\",\"code\":500}}");
        }
    }

    private Map<String, String> restProperties() {
        Map<String, String> props = new HashMap<>(properties());
        props.put(CatalogProperties.URI, "http://127.0.0.1:8181/rest");
        props.put("rest.auth.type", "none");
        props.put("scan-planning-mode", "client");
        return props;
    }

    private String verifyRest() throws Exception {
        Map<String, String> props = restProperties();
        List<List<Integer>> snapshots = restRows(props);
        check(snapshots.equals(List.of(List.of(1, 2), List.of(1, 2, 3, 4))), "REST historical rows differ");
        for (String mode : List.of("missingKms", "credentials", "denied")) {
            Map<String, String> failure = new HashMap<>(props);
            if (mode.equals("missingKms")) {
                failure.remove(CatalogProperties.ENCRYPTION_KMS_TYPE);
            } else {
                failure.put("kms.endpoint", "http://127.0.0.1:8181/kms/" + mode);
            }
            boolean rejected = false;
            try {
                restRows(failure);
            } catch (RuntimeException expected) {
                rejected = true;
            }
            check(rejected, "REST metadata read must reject " + mode);
        }
        return "{\"sdkVersion\":\"1.12.0\",\"catalog\":\"rest\",\"formatVersion\":3,"
                + "\"snapshots\":[[1,2],[1,2,3,4]],\"encryptedManifests\":true,"
                + "\"encryptedManifestLists\":true,\"missingKms\":\"REJECTED\","
                + "\"wrongCredentials\":\"REJECTED\",\"denied\":\"REJECTED\",\"wrongKey\":\"REJECTED\"}";
    }

    private List<List<Integer>> restRows(Map<String, String> props) throws Exception {
        try (RESTCatalog rest = new RESTCatalog(); KeyManagementClient client = EncryptionUtil.createKmsClient(props)) {
            rest.initialize("rest_reference", props);
            Table loaded = rest.loadTable(TableIdentifier.of(REST_DB, "encrypted_v3"));
            TableMetadata metadata = ((HasTableOperations) loaded).operations().current();
            check(metadata.formatVersion() == 3 && !metadata.encryptionKeys().isEmpty(), "REST key chain is absent");
            // The pinned SDK has no REST encryption operations. Build an independent reference read view from
            // the REST response and standard SDK crypto, rather than depending on Doris's production adapter.
            EncryptionManager manager = EncryptionUtil.createEncryptionManager(
                    metadata.encryptionKeys(), metadata.properties(), client);
            Table view = new BaseTable(new StaticTableOperations(metadata,
                    EncryptingFileIO.combine(loaded.io(), manager)) {
                @Override
                public EncryptionManager encryption() {
                    return manager;
                }
            }, loaded.name());
            List<List<Integer>> result = new ArrayList<>();
            for (Snapshot snapshot : view.snapshots()) {
                check(snapshot.keyId() != null, "REST manifest-list key ID is absent");
                try (InputStream input = loaded.io().newInputFile(snapshot.manifestListLocation()).newStream()) {
                    check(Arrays.equals(input.readNBytes(4), "AGS1".getBytes(StandardCharsets.US_ASCII)),
                            "REST manifest list is not encrypted");
                }
                for (ManifestFile manifest : snapshot.allManifests(view.io())) {
                    check(manifest.keyMetadata() != null, "REST manifest encryption metadata is absent");
                    try (InputStream input = loaded.io().newInputFile(manifest.path()).newStream()) {
                        check(Arrays.equals(input.readNBytes(4), "AGS1".getBytes(StandardCharsets.US_ASCII)),
                                "REST manifest is not encrypted");
                    }
                }
                result.add(rows(view, snapshot.snapshotId()));
            }
            Set<String> keys = new HashSet<>();
            try (CloseableIterable<FileScanTask> tasks = view.newScan().planFiles()) {
                for (FileScanTask task : tasks) {
                    check(task.file().keyMetadata() != null, "REST data file key metadata is absent");
                    keys.add(Base64.getEncoder().encodeToString(ByteBuffers.toByteArray(task.file().keyMetadata())));
                    try (InputStream input = loaded.io().newInputFile(task.file().location()).newStream()) {
                        check(Arrays.equals(input.readNBytes(4), "PARE".getBytes(StandardCharsets.US_ASCII)),
                                "REST payload is not native encrypted Parquet");
                    }
                }
            }
            check(keys.size() == 2, "REST data files need independent encryption keys");
            verifyWrongKey(view, metadata);
            return result;
        }
    }

    private void verifySpark(Table table) throws Exception {
        List<Long> snapshots = new ArrayList<>();
        for (Snapshot snapshot : table.snapshots()) {
            snapshots.add(snapshot.snapshotId());
        }
        List<String> command = new ArrayList<>(List.of("/opt/spark/bin/spark-sql", "--master", "local[2]",
                "--driver-class-path", sparkClasspath, "--conf", "spark.executor.extraClassPath=" + sparkClasspath,
                "--conf", "spark.ui.enabled=false", "--conf", "spark.sql.shuffle.partitions=2",
                "--conf", "spark.sql.catalog.reference=org.apache.iceberg.spark.SparkCatalog",
                "--conf", "spark.sql.catalog.reference.type=hive"));
        for (Map.Entry<String, String> property : properties().entrySet()) {
            command.add("--conf");
            command.add("spark.sql.catalog.reference." + property.getKey() + "=" + property.getValue());
        }
        command.add("-e");
        command.add("SELECT concat('sdk:', java_method('org.apache.iceberg.IcebergBuild', 'version')); "
                + "SELECT concat('first:', CAST(id AS STRING)) FROM reference." + DB
                + ".encrypted_v3 VERSION AS OF " + snapshots.get(0) + " ORDER BY id; "
                + "SELECT concat('second:', CAST(id AS STRING)) FROM reference." + DB
                + ".encrypted_v3 VERSION AS OF " + snapshots.get(1) + " ORDER BY id");
        Path stdout = Path.of("/tmp/encryption-spark-reference.out");
        Path stderr = Path.of("/tmp/encryption-spark-reference.log");
        Process process = new ProcessBuilder(command).redirectOutput(stdout.toFile())
                .redirectError(stderr.toFile()).start();
        try {
            check(process.waitFor(90, TimeUnit.SECONDS), "Spark reference query timed out");
            check(process.exitValue() == 0, "Spark reference query failed; inspect its fixture log");
            List<String> rows = Files.readAllLines(stdout).stream().map(String::trim)
                    .filter(line -> line.startsWith("sdk:") || line.startsWith("first:") || line.startsWith("second:"))
                    .toList();
            check(rows.equals(List.of("sdk:1.12.0", "first:1", "first:2", "second:1", "second:2",
                    "second:3", "second:4")), "Spark historical reference rows differ");
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    private void verifyMissingKms() throws Exception {
        Map<String, String> properties = properties();
        properties.remove(CatalogProperties.ENCRYPTION_KMS_TYPE);
        try (HiveCatalog catalog = catalog(properties)) {
            try {
                plan(catalog);
                throw new IllegalStateException("Missing KMS must fail metadata planning");
            } catch (IllegalArgumentException e) {
                check(e.getMessage().contains("without a key management client"), "Unexpected missing-KMS failure");
            }
        }
    }

    private void verifyKmsError(String mode, String expectedCode) throws Exception {
        Map<String, String> properties = properties();
        properties.put("kms.endpoint", "http://localhost:8181/kms/" + mode);
        try (HiveCatalog catalog = catalog(properties)) {
            try {
                plan(catalog);
                throw new IllegalStateException("KMS error must fail metadata planning");
            } catch (RuntimeException e) {
                Throwable cause = e;
                while (cause != null && !(cause instanceof KmsException)) {
                    cause = cause.getCause();
                }
                check(cause instanceof KmsException
                        && expectedCode.equals(((KmsException) cause).awsErrorDetails().errorCode()),
                        "Unexpected KMS error classification");
            }
        }
    }

    private void verifyWrongKey(Table table, TableMetadata metadata) throws Exception {
        try (KeyManagementClient client = EncryptionUtil.createKmsClient(properties())) {
            byte[] wrongBytes = new byte[16];
            new java.security.SecureRandom().nextBytes(wrongBytes);
            ByteBuffer wrongWrappedKey = client.wrapKey(ByteBuffer.wrap(wrongBytes), keyId);
            List<EncryptedKey> wrongKeys = new ArrayList<>();
            for (EncryptedKey key : metadata.encryptionKeys()) {
                wrongKeys.add(new BaseEncryptedKey(key.keyId(),
                        keyId.equals(key.encryptedById()) ? wrongWrappedKey : key.encryptedKeyMetadata(),
                        key.encryptedById(), key.properties()));
            }
            StandardEncryptionManager wrongManager = new StandardEncryptionManager(wrongKeys, keyId, 16, client);
            Snapshot snapshot = table.currentSnapshot();
            ManifestListFile manifestList = new ManifestListFile() {
                @Override
                public String location() {
                    return snapshot.manifestListLocation();
                }

                @Override
                public String encryptionKeyID() {
                    return snapshot.keyId();
                }

                @Override
                public ByteBuffer decryptKeyMetadata(EncryptionManager manager) {
                    return EncryptionUtil.decryptManifestListKeyMetadata(this, manager);
                }
            };
            try {
                EncryptingFileIO.combine(table.io(), wrongManager).newInputFile(manifestList);
                throw new IllegalStateException("Wrong unwrapped key must fail manifest-list decryption");
            } catch (RuntimeException e) {
                Throwable cause = e;
                while (cause != null && !(cause instanceof javax.crypto.AEADBadTagException)) {
                    cause = cause.getCause();
                }
                check(cause instanceof javax.crypto.AEADBadTagException, "Expected authenticated-decryption failure");
            }
        }
    }

    private static void plan(HiveCatalog catalog) throws Exception {
        Table table = catalog.loadTable(TableIdentifier.of(DB, "encrypted_v3"));
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            tasks.iterator().hasNext();
        }
    }

    private static List<Integer> rows(Table table, Long snapshotId) throws IOException {
        IcebergGenerics.ScanBuilder builder = IcebergGenerics.read(table);
        if (snapshotId != null) {
            builder.useSnapshot(snapshotId);
        }
        List<Integer> rows = new ArrayList<>();
        try (CloseableIterable<Record> records = builder.build()) {
            for (Record record : records) {
                rows.add((Integer) record.getField("id"));
            }
        }
        rows.sort(Integer::compareTo);
        return rows;
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private static void reply(HttpExchange request, int status, String response) throws IOException {
        request.getRequestBody().close();
        // REST existence probes use HEAD and must not send a JSON body.
        if ("HEAD".equals(request.getRequestMethod())) {
            request.sendResponseHeaders(status, -1);
            request.close();
            return;
        }
        byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
        request.getResponseHeaders().set("Content-Type", "application/x-amz-json-1.1");
        request.sendResponseHeaders(status, bytes.length);
        try (java.io.OutputStream output = request.getResponseBody()) {
            output.write(bytes);
        }
    }

    /** Fixed, public fixture credentials for disposable Moto/MinIO services only. */
    public static final class FixtureCredentials implements AwsCredentialsProvider {
        public static AwsCredentialsProvider create(Map<String, String> properties) {
            return new FixtureCredentials();
        }

        @Override
        public AwsCredentials resolveCredentials() {
            return AwsBasicCredentials.create("admin", "password");
        }
    }
}
