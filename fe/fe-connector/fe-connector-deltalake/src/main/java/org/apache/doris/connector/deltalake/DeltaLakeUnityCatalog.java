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

import org.apache.doris.connector.deltalake.DeltaLakeVendedFileIO.AccessMode;
import org.apache.doris.connector.metastore.deltalake.uc.UnityCatalogProperties;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.CommitRange;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.commit.CatalogCommitter;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.commit.CommitMetadata;
import io.delta.kernel.commit.CommitResponse;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.commit.PublishFailedException;
import io.delta.kernel.commit.PublishMetadata;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;
import io.delta.kernel.unitycatalog.UCTableIdentifier;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.storage.commit.TableIdentifier;
import io.delta.storage.commit.uccommitcoordinator.UCClient;
import io.delta.storage.commit.uccommitcoordinator.UCDeltaTokenBasedRestClient;
import io.unitycatalog.client.auth.TokenProvider;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/** UC resolves names and authorizes reads. The Delta catalog endpoint owns the managed commit window. */
final class DeltaLakeUnityCatalog implements DeltaLakeTableResolver {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final UnityCatalogProperties properties;
    private final DeltaLakeVendedFileIO.Clients clients;
    private final String api;
    private final String catalog;
    private final TokenProvider tokens;
    private final HttpClient http;
    private final UCDeltaTokenBasedRestClient commits;
    private final UCCatalogManagedClient managedTables;

    DeltaLakeUnityCatalog(UnityCatalogProperties properties, Configuration storage, ConnectorContext context) {
        this.properties = properties;
        clients = new DeltaLakeVendedFileIO.Clients(storage, context);
        catalog = properties.catalog();
        api = properties.origin() + "/api/2.1/unity-catalog/";
        tokens = TokenProvider.create(properties.auth());
        http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        Map<String, String> config = new HashMap<>();
        config.put("uri", properties.origin());
        config.put("credentialVending.enabled", "false");
        properties.auth().forEach((key, value) -> config.put("auth." + key, value));
        commits = new UCDeltaTokenBasedRestClient(config, () -> storage);
        managedTables = new UCCatalogManagedClient(commits);
    }

    @Override
    public List<String> listDatabases() throws IOException {
        return list("schemas", "catalog_name=" + encode(catalog));
    }

    @Override
    public List<String> listTables(String database) throws IOException {
        return list("tables", "catalog_name=" + encode(catalog) + "&schema_name=" + encode(database));
    }

    @Override
    public void createDatabase(String database, Map<String, String> properties) throws IOException {
        requireName(database);
        ObjectNode body = JSON.createObjectNode().put("catalog_name", catalog).put("name", database);
        body.set("properties", JSON.valueToTree(properties));
        request("schemas", body, false);
    }

    @Override
    public void dropDatabase(String database, boolean ifExists, boolean force) throws IOException {
        requireName(database);
        request("DELETE", "schemas/" + encode(catalog + "." + database) + "?force=" + force, null, ifExists);
    }

    @Override
    public Optional<DeltaLakeCreation> createTable(Engine configured, ConnectorCreateTableRequest request)
            throws IOException {
        String db = request.getDbName();
        String table = request.getTableName();
        requireName(db);
        requireName(table);
        DeltaLakeDdl.CreateSpec spec = DeltaLakeDdl.createSpec(request, true);
        List<String> locations = request.getProperties().entrySet().stream()
                .filter(entry -> "location".equalsIgnoreCase(entry.getKey())).map(Map.Entry::getValue).toList();
        if (locations.size() > 1) {
            throw new DorisConnectorException("Duplicate Unity Catalog table location");
        }
        if (locations.isEmpty()) {
            io.delta.storage.commit.uccommitcoordinator.UCDeltaModels.StagingTableInfo staging;
            try {
                staging = commits.createStagingTable(new TableIdentifier(new String[] {catalog, db}, table));
            } catch (IOException | RuntimeException e) {
                // The SDK can include the credential-bearing staging response in exceptions.
                throw new IOException("Unity Catalog staging request failed (" + e.getClass().getSimpleName() + ")");
            }
            String id = staging.getTableId().toString();
            String path = staging.getLocation();
            Engine engine = stagingEngine(id, path, configured);
            Map<String, String> properties = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            properties.putAll(spec.properties());
            for (var required : staging.getRequiredProperties().entrySet()) {
                String supplied = properties.remove(required.getKey());
                if (supplied != null && !supplied.equalsIgnoreCase(required.getValue())) {
                    throw new DorisConnectorException("Unity Catalog requires table property " + required.getKey());
                }
                properties.put(required.getKey(), required.getValue());
            }
            var builder = managedTables.buildCreateTableTransaction(id, path, spec.schema(),
                    DeltaKernelCompat.ENGINE_INFO, new UCTableIdentifier(catalog, db, table));
            var result = DeltaKernelCompat.createTable(engine, path, builder, spec.layout(), properties,
                    request.getComment(), DeltaLakeCatalogType.UC);
            return Optional.of(new Creation(db, table, new DeltaLakeTableReference(path, id, true),
                    result.id(), result.writeFingerprint()));
        }
        return Optional.of(createExternal(configured, request, spec, locations.get(0)));
    }

    private static String ucStorageUri(String location) {
        String scheme = URI.create(location).getScheme();
        // OSS Unity Catalog accepts s3, while Hadoop may qualify the same key as s3a.
        return "s3a".equalsIgnoreCase(scheme) ? "s3" + location.substring(scheme.length()) : location;
    }

    private Engine stagingEngine(String id, String path, Engine configured) throws IOException {
        if (isLocal(path)) {
            return configured;
        }
        checkWritableCloud(path);
        // A catalog-owned staging allocation is not an external location.
        return DefaultEngine.create(new DeltaLakeVendedFileIO(clients, stagingGrant(id, path),
                () -> stagingGrant(id, path)));
    }

    private DeltaLakeVendedFileIO.Grant stagingGrant(String id, String path) throws IOException {
        JsonNode credentials = request("delta/v1/staging-tables/" + encode(id)
                + "/credentials?operation=READ_WRITE", null, false).path("storage-credentials");
        if (credentials.size() != 1) {
            throw new IOException("Unity Catalog did not vend one staging grant");
        }
        JsonNode grant = credentials.get(0);
        if (!"READ_WRITE".equals(grant.path("operation").asText())
                || !new Path(required(grant, "prefix")).equals(new Path(path))) {
            throw new IOException("Unity Catalog staging grant has the wrong scope");
        }
        ObjectNode translated = JSON.createObjectNode();
        if (grant.hasNonNull("expiration-time-ms")) {
            translated.set("expiration_time", grant.get("expiration-time-ms"));
        }
        JsonNode config = grant.path("config");
        translated.putObject("aws_temp_credentials").put("access_key_id", required(config, "s3.access-key-id"))
                .put("secret_access_key", required(config, "s3.secret-access-key"))
                .put("session_token", required(config, "s3.session-token"));
        return grant(id, translated, AccessMode.READ_WRITE);
    }

    private Engine initializationEngine(String path, Engine configured) throws IOException {
        URI uri = URI.create(path);
        if (uri.getScheme() == null || uri.getUserInfo() != null || uri.getQuery() != null
                || uri.getFragment() != null || !new Path(path).isAbsolute()) {
            throw new DorisConnectorException("Unity Catalog requires an absolute storage URI");
        }
        if (isLocal(path)) {
            return configured;
        }
        checkWritableCloud(path);
        JsonNode response = requestPathGrant(path);
        if (properties.configuredStorage()) {
            return configured;
        }
        return DefaultEngine.create(new DeltaLakeVendedFileIO(clients, grant(path, response, AccessMode.READ_WRITE),
                () -> grant(path, requestPathGrant(path), AccessMode.READ_WRITE)));
    }

    private JsonNode requestPathGrant(String path) throws IOException {
        return request("temporary-path-credentials", JSON.createObjectNode()
                .put("url", path).put("operation", "PATH_CREATE_TABLE"), false);
    }

    private Creation createExternal(Engine configured, ConnectorCreateTableRequest request,
            DeltaLakeDdl.CreateSpec spec, String location) throws IOException {
        String canonical = ucStorageUri(location);
        Engine engine = initializationEngine(canonical, configured);
        String path = ucStorageUri(engine.getFileSystemClient().resolvePath(canonical));
        if (isLocal(path)) {
            java.nio.file.Path root = java.nio.file.Path.of(URI.create(path));
            if (Files.exists(root, LinkOption.NOFOLLOW_LINKS)
                    && !Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)) {
                throw new DorisConnectorException("Invalid local Unity Catalog table directory");
            }
        }
        var builder = TableManager.buildCreateTableTransaction(path, spec.schema(), DeltaKernelCompat.ENGINE_INFO);
        var created = DeltaKernelCompat.createTable(engine, path, builder, spec.layout(), spec.properties(),
                request.getComment(), DeltaLakeCatalogType.FILESYSTEM);
        String db = request.getDbName();
        String table = request.getTableName();
        try {
            Snapshot snapshot = TableManager.loadSnapshot(path).atVersion(0).build(engine);
            var body = JSON.createObjectNode().put("name", table).put("catalog_name", catalog).put("schema_name", db)
                    .put("table_type", "EXTERNAL").put("data_source_format", "DELTA").put("storage_location", path);
            body.put("comment", request.getComment());
            body.set("properties", JSON.valueToTree(spec.properties()));
            var columns = body.putArray("columns");
            int pos = 0;
            for (JsonNode field : JSON.readTree(snapshot.getSchema().toJson()).path("fields")) {
                String name = field.path("name").asText();
                JsonNode type = field.path("type");
                String text = type.isTextual() ? type.asText() : type.path("type").asText();
                String typeName = switch (text) {
                    case "integer" -> "INT";
                    default -> text.startsWith("decimal(") ? "DECIMAL" : text.toUpperCase(Locale.ROOT);
                };
                ObjectNode column = columns.addObject().put("name", name).put("position", pos++)
                        .put("type_name", typeName).put("type_text", text)
                        .put("type_json", field.toString()).put("nullable", field.path("nullable").asBoolean());
                int index = snapshot.getPartitionColumnNames().indexOf(name);
                if (index >= 0) {
                    column.put("partition_index", index);
                }
                column.put("comment", field.path("metadata").path("comment").asText(""));
            }
            JsonNode result = request("tables", body, false);
            return new Creation(db, table, new DeltaLakeTableReference(path, required(result, "table_id"), false),
                    created.id(), created.writeFingerprint());
        } catch (UcHttpException failure) {
            // A timeout or an ambiguous server/registration response may have registered v0.
            // Restore only a local pristine log after a definitive denial.
            if (isLocal(path) && Set.of(400, 403, 404, 409).contains(failure.status)) {
                try {
                    // A concurrent registration of this location may already point to our v0.
                    if (failure.status != 409 || !registrationUsesLocation(db, table, path)) {
                        new DeltaLakeCreatedTable(db, table, DeltaLakeTableReference.filesystem(path),
                                created.id(), created.writeFingerprint()).rollback(engine, true);
                    }
                } catch (IOException | RuntimeException cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
    }

    private boolean registrationUsesLocation(String database, String table, String path) throws IOException {
        JsonNode entry = request("tables/" + encode(registeredTableName(database, table)), null, true);
        return entry != null && new Path(required(entry, "storage_location")).equals(new Path(path));
    }

    private record Creation(String database, String table, DeltaLakeTableReference reference,
            String id, String writeFingerprint)
            implements DeltaLakeCreation {
    }

    @Override
    public void dropTable(Engine engine, DeltaLakeTableHandle handle) throws IOException {
        writableTablePath(handle);
        deleteRegistration(handle.getDatabase(), handle.getTable());
    }

    @Override
    public void rollbackCreate(Engine engine, DeltaLakeCreation receipt) throws IOException {
        Creation created = (Creation) receipt;
        var current = tableLocation(receipt.database(), receipt.table());
        if (current.isEmpty()) {
            return;
        }
        DeltaLakeTableReference reference = current.get();
        if (!created.reference().registrationId.equals(reference.registrationId)) {
            throw new DorisConnectorException("Retaining the replacement Unity Catalog table");
        }
        Snapshot snapshot = reference.load(engine(reference, engine), this, receipt.database(), receipt.table(),
                Optional.empty());
        if (!created.id().equals(DeltaKernelCompat.tableId(snapshot)) || snapshot.getVersion() != 0
                || !isLocal(reference.path)) {
            throw new DorisConnectorException("Retaining Unity Catalog CTAS table whose pristine v0 cannot be proved");
        }
        try (Stream<java.nio.file.Path> paths = Files.list(java.nio.file.Path.of(URI.create(reference.path)))) {
            if (paths.anyMatch(path -> !"_delta_log".equals(path.getFileName().toString()))) {
                throw new DorisConnectorException("Retaining Unity Catalog CTAS table containing other files");
            }
        }
        deleteRegistration(receipt.database(), receipt.table());
    }

    private void deleteRegistration(String db, String table) throws IOException {
        requireName(db);
        requireName(table);
        request("DELETE", "tables/" + encode(registeredTableName(db, table)), null, false);
    }

    private static void requireName(String name) {
        if (name.isBlank() || name.contains(".")) {
            throw new DorisConnectorException("Invalid Unity Catalog name");
        }
    }

    private List<String> list(String field, String query) throws IOException {
        List<String> names = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        String token = "";
        do {
            String next = token.isEmpty() ? "" : "&page_token=" + encode(token);
            JsonNode response = request(field + "?" + query + "&max_results=100" + next, null, false);
            for (JsonNode entry : response.path(field)) {
                if (!"tables".equals(field) || isDelta(entry)) {
                    names.add(required(entry, "name"));
                }
            }
            token = response.path("next_page_token").asText("");
            if (!token.isEmpty() && !seen.add(token)) {
                throw new IOException("Unity Catalog returned a repeated pagination token for " + field);
            }
        } while (!token.isEmpty());
        Collections.sort(names);
        return names;
    }

    @Override
    public String registeredTableName(String database, String table) {
        return catalog + "." + database + "." + table;
    }

    @Override
    public Optional<DeltaLakeTableReference> tableLocation(String database, String table) throws IOException {
        // UC's tables API identifies tables by one three-part name; dots in a part are not valid UC names.
        if (database.contains(".") || table.contains(".")) {
            return Optional.empty();
        }
        String name = registeredTableName(database, table);
        JsonNode entry = request("tables/" + encode(name), null, true);
        if (entry == null || !isDelta(entry)) {
            return Optional.empty();
        }
        if (entry.path("browse_only").asBoolean() || entry.hasNonNull("row_filter")) {
            throw new DorisConnectorException("Unity Catalog table is browse-only or has a row filter: " + name);
        }
        for (JsonNode column : entry.path("columns")) {
            if (column.hasNonNull("mask")) {
                throw new DorisConnectorException("Unity Catalog column masks are unsupported for " + name);
            }
        }
        String id = required(entry, "table_id");
        String location = required(entry, "storage_location");
        // Metadata visibility alone does not authorize raw file reads. Ask UC for READ even when the
        // catalog supplies its own storage key. A denied grant never falls back to that key.
        boolean managed = "MANAGED".equals(entry.path("table_type").asText());
        DeltaLakeTableReference reference = new DeltaLakeTableReference(location, id, managed);
        JsonNode grant = readGrant(reference);
        if (needsVendedStorage(reference)) {
            reference.vendedEngine = DefaultEngine.create(new DeltaLakeVendedFileIO(clients,
                    grant(reference, grant), () -> grant(reference, readGrant(reference))));
        }
        return Optional.of(reference);
    }

    private JsonNode readGrant(DeltaLakeTableReference reference) throws IOException {
        return tableGrant(reference, AccessMode.READ);
    }

    JsonNode writeGrant(DeltaLakeTableReference reference) throws IOException {
        return tableGrant(reference, AccessMode.READ_WRITE);
    }

    private JsonNode tableGrant(DeltaLakeTableReference reference, AccessMode mode) throws IOException {
        return request("temporary-table-credentials", JSON.createObjectNode().put("table_id", reference.registrationId)
                .put("operation", mode.name()), false);
    }

    record WriteStorage(Engine engine, DeltaLakeFileIO io, Map<String, String> backendProperties) {
    }

    WriteStorage writeStorage(DeltaLakeTableReference reference, Engine engine, DeltaLakeFileIO io,
            Map<String, String> configured) throws IOException {
        JsonNode response = writeGrant(reference);
        if (!needsVendedStorage(reference)) {
            return new WriteStorage(engine, io, configured);
        }
        DeltaLakeVendedFileIO writeIO = new DeltaLakeVendedFileIO(clients,
                grant(reference.registrationId, response, AccessMode.READ_WRITE),
                () -> grant(reference.registrationId, writeGrant(reference), AccessMode.READ_WRITE));
        return new WriteStorage(DefaultEngine.create(writeIO), writeIO, vendedProperties(response, configured));
    }

    private boolean isLocal(String path) {
        if (!"file".equalsIgnoreCase(new Path(path).toUri().getScheme())) {
            return false;
        }
        String host = URI.create(properties.origin()).getHost();
        if (!Set.of("localhost", "127.0.0.1", "[::1]").contains(host)) {
            throw new DorisConnectorException("UC local-file storage requires a local Unity Catalog server");
        }
        return true;
    }

    private static void checkWritableCloud(String path) {
        String scheme = new Path(path).toUri().getScheme();
        if (!"s3".equalsIgnoreCase(scheme) && !"s3a".equalsIgnoreCase(scheme)) {
            throw new DorisConnectorException("Unsupported UC-vended storage scheme: " + scheme);
        }
    }

    private boolean needsVendedStorage(DeltaLakeTableReference reference) {
        if (isLocal(reference.path)) {
            return false;
        }
        if (properties.configuredStorage()) {
            if (reference.managed) {
                throw new DorisConnectorException("Configured cloud credentials require a UC EXTERNAL table");
            }
            return false;
        }
        checkWritableCloud(reference.path);
        return true;
    }

    @Override
    public Engine engine(DeltaLakeTableReference reference, Engine configured) {
        if (!needsVendedStorage(reference)) {
            return configured;
        }
        synchronized (reference) {
            if (reference.vendedEngine == null) {
                // A deserialized handle and background statistics retain only the registered table coordinates.
                reference.vendedEngine = DefaultEngine.create(new DeltaLakeVendedFileIO(clients, null,
                        () -> grant(reference, readGrant(reference))));
            }
            return reference.vendedEngine;
        }
    }

    private static DeltaLakeVendedFileIO.Grant grant(DeltaLakeTableReference reference, JsonNode response)
            throws IOException {
        return grant(reference.registrationId, response, AccessMode.READ);
    }

    private static DeltaLakeVendedFileIO.Grant grant(String id, JsonNode response, AccessMode mode) throws IOException {
        return new DeltaLakeVendedFileIO.Grant(id, awsCredentials(response),
                response.path("expiration_time").asLong(0), mode);
    }

    @Override
    public Map<String, String> backendProperties(DeltaLakeTableReference reference, Map<String, String> configured)
            throws IOException {
        // A cached handle may predate a revocation. Recheck UC before preparing each BE scan.
        JsonNode grant = readGrant(reference);
        if (!needsVendedStorage(reference)) {
            return configured;
        }
        return vendedProperties(grant, configured);
    }

    private static Map<String, String> vendedProperties(JsonNode grant, Map<String, String> configured)
            throws IOException {
        Map<String, String> result = new HashMap<>(awsCredentials(grant));
        // Only retain transport properties. A catalog role, secret or profile must not override a table grant.
        for (String key : List.of("AWS_REGION", "AWS_ENDPOINT", "use_path_style",
                "AWS_MAX_CONNECTIONS", "AWS_REQUEST_TIMEOUT_MS", "AWS_CONNECTION_TIMEOUT_MS")) {
            if (configured.containsKey(key)) {
                result.put(key, configured.get(key));
            }
        }
        return result;
    }

    private static Map<String, String> awsCredentials(JsonNode grant) throws IOException {
        // The OSS static-session vendor omits expiration_time. Match the UC SDK and let storage
        // validate that token. A supplied expiry must be current.
        if (grant.hasNonNull("expiration_time")
                && grant.path("expiration_time").asLong() <= System.currentTimeMillis()) {
            throw new IOException("UC returned an expired storage grant");
        }
        JsonNode aws = grant.path("aws_temp_credentials");
        return Map.of("AWS_ACCESS_KEY", required(aws, "access_key_id"), "AWS_SECRET_KEY",
                required(aws, "secret_access_key"), "AWS_TOKEN", required(aws, "session_token"));
    }

    @Override
    public Snapshot managedSnapshot(Engine engine, String database, String table, DeltaLakeTableReference reference,
            Optional<Long> version, Optional<Long> timestampMillis) {
        return managedTables.loadSnapshot(engine, reference.registrationId, reference.path,
                new UCTableIdentifier(catalog, database, table), version, timestampMillis);
    }

    Snapshot managedWriteSnapshot(Engine engine, String database, String table, DeltaLakeTableReference ref,
            Optional<Long> version, UnaryOperator<Committer> wrap) {
        UCCatalogManagedClient client = new UCCatalogManagedClient(commits) {
            @Override
            protected Committer createUCCommitter(UCClient uc, String id, String path, UCTableIdentifier identifier) {
                CatalogCommitter delegate = (CatalogCommitter) super.createUCCommitter(uc, id, path, identifier);
                return new WrappedCommitter(delegate, wrap.apply(delegate));
            }
        };
        return client.loadSnapshot(engine, ref.registrationId, ref.path,
                new UCTableIdentifier(catalog, database, table), version, Optional.empty());
    }

    private record WrappedCommitter(CatalogCommitter delegate, Committer writer) implements CatalogCommitter {
        @Override
        public Map<String, String> getRequiredTableProperties() {
            return delegate.getRequiredTableProperties();
        }

        @Override
        public CommitResponse commit(Engine engine, CloseableIterator<Row> actions, CommitMetadata metadata)
                throws CommitFailedException {
            return writer.commit(engine, actions, metadata);
        }

        @Override
        public void publish(Engine engine, PublishMetadata metadata) throws PublishFailedException {
            delegate.publish(engine, metadata);
        }
    }

    @Override
    public String writableTablePath(DeltaLakeTableHandle handle) throws IOException {
        DeltaLakeTableReference current = tableLocation(handle.getDatabase(), handle.getTable())
                .orElseThrow(() -> new DorisConnectorException("Unity Catalog write target disappeared"));
        DeltaLakeTableReference original = handle.reference();
        if (!current.registrationId.equals(original.registrationId) || current.managed != original.managed
                || !new Path(current.path).equals(new Path(original.path))) {
            throw new DorisConnectorException("Unity Catalog write target was replaced");
        }
        return original.path;
    }

    @Override
    public CommitRange managedCommitRange(Engine engine, String database, String table,
            DeltaLakeTableReference reference, long start, long end) {
        return managedTables.loadCommitRange(engine, reference.registrationId, reference.path,
                new UCTableIdentifier(catalog, database, table), Optional.of(start), Optional.empty(),
                Optional.of(end), Optional.empty());
    }

    private JsonNode request(String resource, JsonNode body, boolean allowMissing) throws IOException {
        return request(body == null ? "GET" : "POST", resource, body, allowMissing);
    }

    private JsonNode request(String method, String resource, JsonNode body, boolean allowMissing) throws IOException {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(api + resource)).timeout(Duration.ofSeconds(30))
                .header("Accept", "application/json");
        String token = tokens.accessToken();
        if (!token.isEmpty()) {
            request.header("Authorization", "Bearer " + token);
        }
        if (body != null) {
            request.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(body.toString()));
        } else {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        }
        HttpResponse<String> response;
        try {
            response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted reading Unity Catalog", e);
        }
        if (response.statusCode() == 404 && allowMissing) {
            return null;
        }
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            // In particular, never include credential response bodies in diagnostics.
            throw new UcHttpException(resource.split("[?/]")[0], response.statusCode());
        }
        try {
            return "DELETE".equals(method) || response.body().isBlank()
                    ? JSON.createObjectNode() : JSON.readTree(response.body());
        } catch (IOException e) {
            // A Jackson parse exception can include bytes from the credential response.
            throw new IOException("Invalid Unity Catalog JSON response");
        }
    }

    private static final class UcHttpException extends DorisConnectorException {
        private final int status;

        UcHttpException(String operation, int status) {
            super("Unity Catalog " + operation + " returned HTTP " + status);
            this.status = status;
        }
    }

    private static String required(JsonNode entry, String field) throws IOException {
        String value = entry.path(field).asText("");
        if (value.isEmpty()) {
            throw new IOException("Missing " + field + " in Unity Catalog response");
        }
        return value;
    }

    private static boolean isDelta(JsonNode entry) {
        String type = entry.path("table_type").asText();
        return ("EXTERNAL".equals(type) || "MANAGED".equals(type))
                && "DELTA".equals(entry.path("data_source_format").asText());
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    @Override
    public void close() throws IOException {
        try {
            commits.close();
        } finally {
            clients.close();
        }
    }
}
