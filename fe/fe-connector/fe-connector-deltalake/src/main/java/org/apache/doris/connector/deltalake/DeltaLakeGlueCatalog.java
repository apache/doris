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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.metastore.deltalake.glue.GlueCatalogProperties;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;

import com.google.common.io.Closer;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.engine.Engine;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.GlueClientBuilder;
import software.amazon.awssdk.services.glue.model.Database;
import software.amazon.awssdk.services.glue.model.DatabaseInput;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.GlueException;
import software.amazon.awssdk.services.glue.model.StorageDescriptor;
import software.amazon.awssdk.services.glue.model.Table;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.StsClientBuilder;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

/** Glue resolves registrations. Delta Kernel reads the transaction log using the catalog's storage configuration. */
final class DeltaLakeGlueCatalog implements DeltaLakeTableResolver {
    private static final Logger LOG = LogManager.getLogger(DeltaLakeGlueCatalog.class);
    private static final Set<String> CREATE_REJECTIONS = Set.of("AlreadyExistsException", "EntityNotFoundException",
            "InvalidInputException", "AccessDeniedException");
    private static final Set<String> PROVIDER_KEYS =
            Set.of("table_type", "spark.sql.sources.provider", "classification");
    private static final String SYMLINK_INPUT_FORMAT = "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat";

    private final String catalogId;
    private final Closer resources = Closer.create();
    private final GlueClient glue;
    private final DeltaLakeFileIO fileIO;

    DeltaLakeGlueCatalog(GlueCatalogProperties properties) {
        this(properties, (DeltaLakeFileIO) null);
    }

    DeltaLakeGlueCatalog(GlueCatalogProperties properties, DeltaLakeFileIO fileIO) {
        this(properties, fileIO, GlueClient.builder().httpClientBuilder(UrlConnectionHttpClient.builder()),
                StsClient.builder().httpClientBuilder(UrlConnectionHttpClient.builder()));
    }

    DeltaLakeGlueCatalog(GlueCatalogProperties properties, GlueClientBuilder glueBuilder, StsClientBuilder stsBuilder) {
        this(properties, null, glueBuilder, stsBuilder);
    }

    private DeltaLakeGlueCatalog(GlueCatalogProperties properties, DeltaLakeFileIO fileIO,
            GlueClientBuilder glueBuilder, StsClientBuilder stsBuilder) {
        this.fileIO = fileIO;
        catalogId = properties.catalogId();
        Region region = Region.of(properties.region());
        try {
            AwsCredentialsProvider credentials = sourceCredentials(properties);
            if (properties.roleArn() != null) {
                StsClient sts = own(stsBuilder.region(region).credentialsProvider(credentials).build());
                credentials = own(StsAssumeRoleCredentialsProvider.builder().stsClient(sts)
                        .refreshRequest(request -> request.roleArn(properties.roleArn())
                                .roleSessionName("doris-deltalake-glue").externalId(properties.externalId()))
                        .build());
            }
            URI endpoint = properties.endpoint();
            if (endpoint != null) {
                glueBuilder.endpointOverride(endpoint);
            }
            glue = own(glueBuilder.region(region).credentialsProvider(credentials).build());
        } catch (RuntimeException | Error failure) {
            try {
                resources.close();
            } catch (IOException | RuntimeException | Error closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    private AwsCredentialsProvider sourceCredentials(GlueCatalogProperties properties) {
        if (properties.accessKey() == null) {
            return own(DefaultCredentialsProvider.builder().build());
        }
        AwsCredentials credentials = properties.sessionToken() == null
                ? AwsBasicCredentials.create(properties.accessKey(), properties.secretKey())
                : AwsSessionCredentials.create(properties.accessKey(), properties.secretKey(),
                        properties.sessionToken());
        return StaticCredentialsProvider.create(credentials);
    }

    private <T extends SdkAutoCloseable> T own(T resource) {
        resources.register(resource::close);
        return resource;
    }

    @Override
    public List<String> listDatabases() {
        return call("GetDatabases", () -> {
            List<String> names = new ArrayList<>();
            glue.getDatabasesPaginator(request -> request.catalogId(catalogId))
                    .forEach(page -> page.databaseList().forEach(database -> names.add(database.name())));
            return names;
        });
    }

    @Override
    public List<String> listTables(String database) {
        return call("GetTables", () -> {
            List<String> names = new ArrayList<>();
            try {
                glue.getTablesPaginator(request -> request.catalogId(catalogId).databaseName(database))
                        .forEach(page -> page.tableList().stream().filter(DeltaLakeGlueCatalog::isDelta)
                                .map(Table::name).forEach(names::add));
            } catch (EntityNotFoundException e) {
                return List.of();
            }
            return names;
        });
    }

    @Override
    public Optional<DeltaLakeTableReference> tableLocation(String database, String table) {
        return getTable(database, table).filter(DeltaLakeGlueCatalog::isDelta).map(entry ->
                DeltaLakeTableReference.filesystem(tableRoot(entry.storageDescriptor(),
                        registeredTableName(database, table))));
    }

    private Optional<Table> getTable(String database, String table) {
        return call("GetTable", () -> {
            try {
                return Optional.of(glue.getTable(request -> request.catalogId(catalogId)
                        .databaseName(database).name(table)).table());
            } catch (EntityNotFoundException e) {
                return Optional.empty();
            }
        });
    }

    @Override
    public void createDatabase(String database, Map<String, String> properties) {
        requireName(database);
        Map<String, String> options = databaseProperties(properties);
        String location = options.remove("location");
        String comment = options.remove("comment");
        String description = options.remove("description");
        var input = DatabaseInput.builder().name(database).description(comment == null ? description : comment)
                .parameters(options);
        if (location != null) {
            input.locationUri(validateLocation(location, database));
        }
        call("CreateDatabase", () -> glue.createDatabase(
                request -> request.catalogId(catalogId).databaseInput(input.build())));
    }

    @Override
    public void dropDatabase(String database, boolean ifExists, boolean force) {
        requireName(database);
        call("DeleteDatabase", () -> {
            try {
                if (!force) {
                    for (var page : glue.getTablesPaginator(
                            request -> request.catalogId(catalogId).databaseName(database))) {
                        if (!page.tableList().isEmpty()) {
                            throw new DorisConnectorException("Glue database is not empty: " + database);
                        }
                    }
                }
                return glue.deleteDatabase(request -> request.catalogId(catalogId).name(database));
            } catch (EntityNotFoundException e) {
                if (ifExists) {
                    return null;
                }
                throw e;
            }
        });
    }

    private static Map<String, String> databaseProperties(Map<String, String> properties) {
        Map<String, String> unique = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        properties.forEach((key, value) -> {
            if (unique.putIfAbsent(key, value) != null) {
                throw new DorisConnectorException("Duplicate Glue database property: " + key);
            }
        });
        return unique;
    }

    @Override
    public Optional<DeltaLakeCreatedTable> createTable(Engine engine, ConnectorCreateTableRequest request)
            throws IOException {
        String db = request.getDbName();
        String table = request.getTableName();
        requireName(db);
        requireName(table);
        DeltaLakeDdl.CreateSpec spec = DeltaLakeDdl.createSpec(request, true);
        Map<String, String> parameters = DeltaLakeGlueTableMetadata.createParameters(spec.properties());
        List<String> explicit = request.getProperties().entrySet().stream()
                .filter(entry -> "location".equalsIgnoreCase(entry.getKey())).map(Map.Entry::getValue).toList();
        if (explicit.size() > 1) {
            throw new DorisConnectorException("Duplicate Glue table location");
        }
        Database database = call("GetDatabase", () -> glue.getDatabase(
                r -> r.catalogId(catalogId).name(db)).database());
        String name = registeredTableName(db, table);
        String root = explicit.isEmpty()
                ? new Path(validateLocation(database.locationUri(), db), table).toString() : explicit.get(0);
        String path = fileIO.resolvePath(validateLocation(root, name));
        validateLocation(path, name);
        if (isLocal(path)) {
            checkLocalDirectories(path);
        }
        var builder = TableManager.buildCreateTableTransaction(path, spec.schema(), DeltaKernelCompat.ENGINE_INFO);
        var result = DeltaKernelCompat.createTable(engine, path, builder, spec.layout(), spec.properties(),
                request.getComment(), DeltaLakeCatalogType.GLUE);
        DeltaLakeCreatedTable creation = new DeltaLakeCreatedTable(db, table,
                DeltaLakeTableReference.filesystem(path), result.id(), result.writeFingerprint());
        Snapshot snapshot = TableManager.loadSnapshot(path).atVersion(0).build(engine);
        var input = DeltaLakeGlueTableMetadata.create(table, path, request.getComment(), parameters, snapshot);
        try {
            glue.createTable(r -> r.catalogId(catalogId).databaseName(db).tableInput(input));
        } catch (GlueException failure) {
            RuntimeException safe = sanitizedFailure("CreateTable", failure);
            if (isLocal(path) && failure.statusCode() >= 400 && failure.statusCode() < 500
                    && CREATE_REJECTIONS.contains(errorCode(failure))) {
                rollbackRejectedCreate(engine, creation, safe);
            }
            throw safe;
        } catch (SdkException failure) {
            throw sanitizedFailure("CreateTable", failure);
        }
        return Optional.of(creation);
    }

    private void rollbackRejectedCreate(Engine engine, DeltaLakeCreatedTable created, RuntimeException failure) {
        try {
            Optional<Table> existing = getTable(created.database(), created.table());
            // Even a non-Delta registration can point at the same storage.
            if (existing.isEmpty() || findLocation(existing.get().storageDescriptor())
                    .map(location -> !samePath(location, created.path())).orElse(false)) {
                created.rollback(engine, true);
            }
        } catch (IOException | RuntimeException cleanup) {
            failure.addSuppressed(cleanup);
        }
    }

    @Override
    public String writableTablePath(DeltaLakeTableHandle handle) {
        return validatedTable(handle).location();
    }

    @Override
    public void dropTable(Engine engine, DeltaLakeTableHandle handle) {
        Snapshot current = TableManager.loadSnapshot(writableTablePath(handle)).build(engine);
        if (!handle.getTableId().equals(DeltaKernelCompat.tableId(current))) {
            throw new DorisConnectorException("Delta Glue table was replaced before DROP TABLE");
        }
        writableTablePath(handle);
        deleteRegistration(handle.getDatabase(), handle.getTable());
    }

    @Override
    public void rollbackCreate(Engine engine, DeltaLakeCreation receipt) throws IOException {
        DeltaLakeCreatedTable created = (DeltaLakeCreatedTable) receipt;
        Optional<Table> current = getTable(receipt.database(), receipt.table());
        if (current.isEmpty()) {
            return;
        }
        if (!isDelta(current.get()) || !samePath(created.path(), tableRoot(current.get().storageDescriptor(),
                registeredTableName(receipt.database(), receipt.table())))) {
            throw new DorisConnectorException("Retaining the replacement Glue table");
        }
        Snapshot snapshot = TableManager.loadSnapshot(created.path()).build(engine);
        if (!created.id().equals(DeltaKernelCompat.tableId(snapshot)) || snapshot.getVersion() != 0) {
            throw new DorisConnectorException("Retaining Glue CTAS table whose pristine v0 cannot be proved");
        }
        Path path = new Path(created.path());
        for (var child : fileIO.fileSystem(path).listStatus(path)) {
            if (!"_delta_log".equals(child.getPath().getName()) || !child.isDirectory()) {
                throw new DorisConnectorException("Retaining Glue CTAS table containing other files");
            }
        }
        deleteRegistration(receipt.database(), receipt.table());
        if (isLocal(created.path())) {
            created.rollback(engine, true);
        }
    }

    @Override
    public void afterAlter(Engine engine, DeltaLakeTableHandle handle) {
        try {
            // Capture the Glue version before loading the snapshot, so a concurrent UpdateTable
            // cannot make an older snapshot overwrite a newer registration.
            Registration current = validatedTable(handle);
            Snapshot snapshot = TableManager.loadSnapshot(current.location()).build(engine);
            if (!handle.getTableId().equals(DeltaKernelCompat.tableId(snapshot))) {
                throw new DorisConnectorException("Delta Glue table was replaced after ALTER TABLE");
            }
            Table entry = current.table();
            var input = DeltaLakeGlueTableMetadata.update(entry, snapshot);
            call("UpdateTable", () -> glue.updateTable(request -> request.catalogId(catalogId)
                    .databaseName(handle.getDatabase()).tableInput(input).versionId(entry.versionId())));
        } catch (RuntimeException failure) {
            LOG.warn("Delta ALTER TABLE committed, but Glue metadata synchronization failed for {}.{} ({})",
                    handle.getDatabase(), handle.getTable(), failure.getClass().getSimpleName());
        }
    }

    private record Registration(Table table, String location) {
    }

    private Registration validatedTable(DeltaLakeTableHandle handle) {
        Table table = getTable(handle.getDatabase(), handle.getTable()).filter(DeltaLakeGlueCatalog::isDelta)
                .orElseThrow(() -> new DorisConnectorException("Delta Glue registration no longer exists"));
        String name = registeredTableName(handle.getDatabase(), handle.getTable());
        String path = tableRoot(table.storageDescriptor(), name);
        if (!samePath(path, handle.getPath())) {
            throw new DorisConnectorException("Delta Glue registration location changed");
        }
        return new Registration(table, handle.getPath());
    }

    private void deleteRegistration(String database, String table) {
        call("DeleteTable", () -> glue.deleteTable(request -> request.catalogId(catalogId)
                .databaseName(database).name(table)));
    }

    private static boolean samePath(String a, String b) {
        return canonicalPath(a).equals(canonicalPath(b));
    }

    private static Path canonicalPath(String path) {
        return new Path(path.startsWith("s3a:") ? "s3:" + path.substring(4) : path);
    }

    private static boolean isLocal(String path) {
        return "file".equalsIgnoreCase(new Path(path).toUri().getScheme());
    }

    private static void checkLocalDirectories(String path) {
        var root = java.nio.file.Path.of(new Path(path).toUri());
        for (var directory : List.of(root, root.resolve("_delta_log"))) {
            if (Files.exists(directory, LinkOption.NOFOLLOW_LINKS)
                    && !Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
                throw new DorisConnectorException("Glue CREATE TABLE requires a native local directory");
            }
        }
    }

    private static void requireName(String name) {
        if (StringUtils.isBlank(name) || ".".equals(name) || "..".equals(name)
                || name.indexOf('/') >= 0 || name.indexOf('\\') >= 0 || name.indexOf(':') >= 0) {
            throw new DorisConnectorException("Invalid Glue database or table name");
        }
    }

    private static <T> T call(String operation, Supplier<T> request) {
        try {
            return request.get();
        } catch (SdkException failure) {
            throw sanitizedFailure(operation, failure);
        }
    }

    private static RuntimeException sanitizedFailure(String operation, SdkException failure) {
        if (failure instanceof GlueException glueFailure) {
            String code = errorCode(glueFailure);
            var safe = GlueException.builder().statusCode(glueFailure.statusCode())
                    .message("Glue " + operation + " failed with HTTP " + glueFailure.statusCode());
            if (CREATE_REJECTIONS.contains(code)) {
                safe.awsErrorDetails(AwsErrorDetails.builder().errorCode(code).build());
                safe.message("Glue " + operation + " failed: " + code + " (HTTP " + glueFailure.statusCode() + ")");
            }
            return safe.build();
        }
        return new DorisConnectorException(
                "Glue " + operation + " failed (" + failure.getClass().getSimpleName() + ")");
    }

    private static String errorCode(GlueException failure) {
        var details = failure.awsErrorDetails();
        return details == null ? failure.getClass().getSimpleName() : Objects.toString(details.errorCode(), "");
    }

    private static boolean isDelta(Table table) {
        return table.parameters().entrySet().stream().anyMatch(entry ->
                PROVIDER_KEYS.contains(entry.getKey().toLowerCase(Locale.ROOT))
                        && "delta".equalsIgnoreCase(StringUtils.trim(entry.getValue())));
    }

    private static String tableRoot(StorageDescriptor storage, String name) {
        if (storage != null && SYMLINK_INPUT_FORMAT.equalsIgnoreCase(storage.inputFormat())) {
            throw new DorisConnectorException("Symlink manifest is not a native Delta table location for " + name);
        }
        return validateLocation(findLocation(storage).orElse(null), name);
    }

    private static Optional<String> findLocation(StorageDescriptor storage) {
        String location = storage == null ? null : StringUtils.trimToNull(storage.location());
        if (storage != null && missingOrPlaceholder(location) && storage.serdeInfo() != null) {
            location = StringUtils.trimToNull(storage.serdeInfo().parameters().get("path"));
        }
        return Optional.ofNullable(location);
    }

    private static String validateLocation(String raw, String name) {
        String location = StringUtils.trimToNull(raw);
        if (missingOrPlaceholder(location)) {
            throw new DorisConnectorException("Missing storage location for Delta Glue table " + name);
        }
        Path path;
        URI parsed;
        try {
            path = new Path(location);
            parsed = URI.create(location.replace(" ", "%20"));
        } catch (IllegalArgumentException e) {
            throw new DorisConnectorException("Invalid storage location for Delta Glue table " + name);
        }
        URI uri = path.toUri();
        String scheme = uri.getScheme();
        if (!path.isAbsolute() || parsed.getRawUserInfo() != null || parsed.getRawQuery() != null
                || parsed.getRawFragment() != null || parsed.isOpaque()
                || ("file".equalsIgnoreCase(scheme) && uri.getAuthority() != null)
                || (scheme != null && !"file".equalsIgnoreCase(scheme) && StringUtils.isBlank(uri.getAuthority()))) {
            throw new DorisConnectorException("Invalid storage location for Delta Glue table " + name);
        }
        if ((parsed.getPath() + "/").contains("/_symlink_format_manifest/")) {
            throw new DorisConnectorException("Symlink manifest is not a native Delta table location for " + name);
        }
        if (Arrays.stream(parsed.getPath().split("/")).anyMatch(DeltaLakeGlueCatalog::missingOrPlaceholder)) {
            throw new DorisConnectorException("Invalid placeholder storage location for Delta Glue table " + name);
        }
        return location;
    }

    private static boolean missingOrPlaceholder(String location) {
        // Spark's Hive catalog can put a synthetic warehouse path here and the real root in SerDe.
        return location == null || StringUtils.stripEnd(location, "/").endsWith("-__PLACEHOLDER__");
    }

    @Override
    public String registeredTableName(String database, String table) {
        // Use the source identifier, including the requested Glue account when supplied.
        return (catalogId == null ? "" : catalogId + ".") + database + "." + table;
    }

    @Override
    public void close() throws IOException {
        resources.close();
    }
}
