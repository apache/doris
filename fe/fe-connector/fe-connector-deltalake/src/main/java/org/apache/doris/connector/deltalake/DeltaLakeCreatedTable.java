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

import org.apache.doris.connector.spi.DorisConnectorException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.engine.Engine;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.net.URI;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

/** Receipt for the v0 written by this CREATE; independent of the nested INSERT statement's scope. */
record DeltaLakeCreatedTable(String database, String table, DeltaLakeTableReference reference,
        String id, String writeFingerprint, UUID ownerToken) implements DeltaLakeCreation {
    private static final Logger LOG = LogManager.getLogger(DeltaLakeCreatedTable.class);
    private static final String ZERO = "00000000000000000000";
    private static final String JSON = ZERO + ".json";
    private static final Set<String> V0_METADATA = Set.of(JSON, ZERO + ".crc", "." + JSON + ".crc",
            "." + ZERO + ".crc.crc");
    private static final ObjectMapper MAPPER = new ObjectMapper();

    DeltaLakeCreatedTable {
        Objects.requireNonNull(ownerToken, "ownerToken");
    }

    String path() {
        return reference.path;
    }

    void rollback(Engine engine) throws IOException {
        rollback(engine, false);
    }

    void rollback(Engine engine, boolean preserveDirectory) throws IOException {
        String path = path();
        URI uri = URI.create(path);
        if (!"file".equalsIgnoreCase(uri.getScheme())) {
            throw retained("storage does not support guarded local metadata cleanup");
        }
        Path destination = Path.of(uri);
        if (!Files.isDirectory(destination.getParent(), LinkOption.NOFOLLOW_LINKS)
                || !Files.isDirectory(destination, LinkOption.NOFOLLOW_LINKS)
                || !Files.isDirectory(destination.resolve("_delta_log"), LinkOption.NOFOLLOW_LINKS)) {
            throw retained("a database, table or log directory changed");
        }
        Object identity = directoryIdentity(destination);
        Object logIdentity = directoryIdentity(destination.resolve("_delta_log"));
        Snapshot current = TableManager.loadSnapshot(path).build(engine);
        if (!id.equals(DeltaKernelCompat.tableId(current)) || current.getVersion() != 0) {
            throw retained("its identity or committed version changed");
        }
        // Anchor path operations to the table that was checked. If another client removes and
        // recreates this name, the replacement has no such randomly named link; traversing it
        // fails. The link points to this directory itself, never to an external destination.
        String key = ".doris-ctas-" + UUID.randomUUID();
        Path rootAnchor = destination.resolve(key);
        Files.createSymbolicLink(rootAnchor, Path.of("."));
        Path log = rootAnchor.resolve("_delta_log");
        Path logAnchor = log.resolve(key);
        Path backup = null;
        List<String> moved = new ArrayList<>();
        boolean discardBackup = false;
        Throwable primary = null;
        try {
            if (!identity.equals(attributes(rootAnchor).fileKey()) || !identity.equals(directoryIdentity(destination))
                    || !children(rootAnchor).equals(Set.of("_delta_log", key))
                    || !Files.isDirectory(log, LinkOption.NOFOLLOW_LINKS)) {
                throw retained("the table has other files or its directory identity cannot be verified");
            }
            Files.createSymbolicLink(logAnchor, Path.of("."));
            if (!logIdentity.equals(attributes(logAnchor).fileKey()) || !logIdentity.equals(directoryIdentity(log))) {
                throw retained("the log directory changed");
            }
            Set<String> files = children(logAnchor);
            files.remove(key);
            if (!files.contains(JSON) || !V0_METADATA.containsAll(files) || !isOwnCommit(logAnchor.resolve(JSON))) {
                throw retained("the log is no longer the pristine v0 created by this statement");
            }
            backup = Files.createTempDirectory(destination.getParent(), ".doris-ctas-recovery-");
            // Keep recoverable copies and remove only our metadata. No recursive delete is
            // permitted, including after a concurrent writer creates a Parquet file or a v1 log.
            // Keep v0 visible while withdrawing its optional checksum. Once v0 has been
            // withdrawn, a new CREATE may publish its own checksum under the same filename.
            files.remove(JSON);
            List<String> ordered = new ArrayList<>(files);
            ordered.add(JSON);
            for (String file : ordered) {
                if (!Files.isRegularFile(logAnchor.resolve(file), LinkOption.NOFOLLOW_LINKS)) {
                    throw retained("the type of a v0 metadata file changed");
                }
                Files.move(logAnchor.resolve(file), backup.resolve(file), StandardCopyOption.ATOMIC_MOVE);
                moved.add(file);
            }
            if (!isOwnCommit(backup.resolve(JSON))) {
                throw retained("the v0 commit changed while checking it");
            }
            Files.delete(logAnchor);
            deleteEmptyDirectory(log); // atomically fails when another commit exists
            Files.delete(rootAnchor);
            // A replacement Delta directory is nonempty. Recheck its inode before attempting
            // the nonrecursive removal so a prior DROP/recreate remains untouched.
            if (!identity.equals(directoryIdentity(destination))) {
                throw retained("the table was replaced");
            }
            if (!preserveDirectory) {
                deleteEmptyDirectory(destination);
            }
            discardBackup = true;
        } catch (IOException | RuntimeException failure) {
            primary = failure;
            if (!moved.isEmpty()) {
                try {
                    if (!Files.exists(rootAnchor, LinkOption.NOFOLLOW_LINKS)
                            && identity.equals(directoryIdentity(destination))) {
                        Files.createSymbolicLink(rootAnchor, Path.of("."));
                    }
                    if (!identity.equals(attributes(rootAnchor).fileKey())) {
                        throw retained("table replaced; original metadata is at " + backup);
                    }
                    try {
                        Files.createDirectory(log);
                    } catch (FileAlreadyExistsException exists) {
                        if (!Files.isDirectory(log, LinkOption.NOFOLLOW_LINKS)
                                || (Files.exists(log.resolve(JSON)) && !isOwnCommit(log.resolve(JSON)))) {
                            throw retained("replacement log; original metadata is at " + backup);
                        }
                    }
                    // A hard link publishes complete bytes and does not replace a concurrent file.
                    for (int i = moved.size() - 1; i >= 0; --i) {
                        String file = moved.get(i);
                        Files.createLink(log.resolve(file), backup.resolve(file));
                    }
                    discardBackup = true; // All backup entries have been restored.
                } catch (IOException | RuntimeException restore) {
                    failure.addSuppressed(restore);
                }
            }
            throw failure;
        } finally {
            deleteTemporaryPath(logAnchor, primary);
            deleteTemporaryPath(rootAnchor, primary);
            if (backup != null && (discardBackup || moved.isEmpty())) {
                for (String file : moved) {
                    deleteTemporaryPath(backup.resolve(file), primary);
                }
                deleteTemporaryPath(backup, primary);
            }
        }
    }

    private static void deleteTemporaryPath(Path path, Throwable primary) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException | RuntimeException e) {
            if (primary != null) {
                primary.addSuppressed(e);
            } else {
                LOG.warn("Could not clean up temporary Delta CTAS path {}", path, e);
            }
        }
    }

    static void deleteEmptyDirectory(Path directory) throws IOException {
        // Files.delete may unlink a regular file that replaced this directory. Use an operation
        // that is atomically directory-only and nonrecursive, including on macOS's JDK provider.
        try (DirectoryStream<Path> parent = Files.newDirectoryStream(directory.getParent())) {
            if (parent instanceof SecureDirectoryStream<Path> secure) {
                secure.deleteDirectory(directory.getFileName());
                return;
            }
        }
        // The macOS JDK has no SecureDirectoryStream. A trailing slash makes a POSIX
        // path directory-only, but Path.of(String) strips it. URI decoding preserves the
        // encoded final separator on Unix. Retain the table if the provider normalizes it.
        Path onlyDirectory = Path.of(URI.create(directory.toUri().toASCIIString() + "%2F"));
        if (!onlyDirectory.toString().endsWith("/") || Files.isSymbolicLink(directory)) {
            throw new IOException("Cannot safely remove CTAS directory: " + directory);
        }
        Files.delete(onlyDirectory);
    }

    private Object directoryIdentity(Path directory) throws IOException {
        BasicFileAttributes attrs =
                Files.readAttributes(directory, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attrs.isDirectory() || attrs.fileKey() == null) {
            throw retained("cannot verify directory identity: " + directory);
        }
        return attrs.fileKey();
    }

    private static BasicFileAttributes attributes(Path path) throws IOException {
        return Files.readAttributes(path, BasicFileAttributes.class);
    }

    private static Set<String> children(Path directory) throws IOException {
        try (Stream<Path> entries = Files.list(directory)) {
            Set<String> result = new HashSet<>();
            entries.forEach(entry -> result.add(entry.getFileName().toString()));
            return result;
        }
    }

    private boolean isOwnCommit(Path file) throws IOException {
        boolean ours = false;
        for (String line : Files.readAllLines(file)) {
            JsonNode action = MAPPER.readTree(line);
            if (action.has("add") || action.has("remove")) {
                return false;
            }
            if (action.has("metaData")) {
                ours = id.equals(action.path("metaData").path("id").textValue());
            }
        }
        return ours;
    }

    private DorisConnectorException retained(String reason) {
        return new DorisConnectorException("Retaining failed CTAS table " + path() + ": " + reason);
    }
}
