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

package org.apache.doris.connector.iceberg;

import com.fasterxml.jackson.core.JsonGenerator;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import org.apache.avro.InvalidAvroMagicException;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DorisRelocatedFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.InternalData;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestListFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.avro.AvroIterable;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.util.JsonUtil;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.regex.Pattern;

/** Serializable, borrowed read view for table-relative format v4 locations. */
public final class IcebergV4FileIO implements FileIO {
    private static final long serialVersionUID = 1L;
    private static final Pattern SCHEME = Pattern.compile("^[a-zA-Z][a-zA-Z0-9+.-]*:.*", Pattern.DOTALL);
    private final FileIO delegate;
    private final String tableLocation;
    private final Map<String, MetadataLocation> taskLocations;
    private final transient TableMetadata metadata;
    private transient Snapshot selectedSnapshot;
    private transient ListProducers listProducers = new ListProducers();
    private transient LoadingCache<String, Integer> manifestVersions;
    private transient LoadingCache<Long, MetadataHeader> snapshotHeaders;
    private transient ConcurrentMap<String, MetadataLocation> metadataLocations;
    private transient ConcurrentMap<String, FutureTask<Void>> manifestReads;

    public IcebergV4FileIO(FileIO delegate, String tableLocation) {
        this(delegate, tableLocation, null);
    }

    public IcebergV4FileIO(FileIO delegate, String tableLocation, TableMetadata metadata) {
        this(delegate, tableLocation, metadata, Map.of());
    }

    private IcebergV4FileIO(FileIO delegate, String tableLocation,
            TableMetadata metadata, Map<String, MetadataLocation> taskLocations) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.tableLocation = tableLocation;
        this.metadata = metadata;
        this.taskLocations = Map.copyOf(taskLocations);
    }

    /** Exposes borrowed decorators without moving file operations outside their authentication scope. */
    public interface Delegating extends FileIO {
        FileIO delegate();
    }

    public static IcebergV4FileIO find(FileIO io) {
        while (io instanceof Delegating) {
            io = ((Delegating) io).delegate();
        }
        return io instanceof IcebergV4FileIO ? (IcebergV4FileIO) io : null;
    }

    public FileIO delegate() {
        return delegate;
    }

    public IcebergV4FileIO withDelegate(FileIO replacement) {
        IcebergV4FileIO view = new IcebergV4FileIO(replacement, tableLocation, metadata, taskLocations);
        // Per-consumer authentication changes the IO delegate, not this statement's frozen path provenance.
        view.selectedSnapshot = selectedSnapshot;
        view.listProducers = listProducers;
        view.metadataLocations = locations();
        view.manifestReads = manifestReads();
        return view;
    }

    /** Bind just this task's concrete reference; neither metadata JSON nor snapshot history crosses the wire. */
    public IcebergV4FileIO forManifest(ManifestFile file) {
        prepareManifest(file);
        MetadataLocation location = locations().get(file.path());
        return new IcebergV4FileIO(delegate, tableLocation, null,
                location == null ? Map.of() : Map.of(file.path(), location));
    }

    public IcebergV4FileIO forManifestList(ManifestListFile file, long snapshotId) {
        if (!file.location().startsWith("/")) {
            return new IcebergV4FileIO(delegate, tableLocation);
        }
        MetadataHeader header = snapshotHeader(file, snapshotId);
        return new IcebergV4FileIO(delegate, tableLocation, null,
                Map.of(file.location(), new MetadataLocation(header.location, snapshotId)));
    }

    public static String resolve(String tableLocation, String path) {
        Objects.requireNonNull(path, "path");
        if (isAbsolute(path)) {
            return path;
        }
        if (tableLocation == null || tableLocation.isEmpty()) {
            throw new IllegalArgumentException("Relative Iceberg v4 path requires a table location: " + path);
        }
        // Duplicate separators are part of an object-store key, including at the concatenation boundary.
        return tableLocation + "/" + path;
    }

    private static boolean isAbsolute(String path) {
        return SCHEME.matcher(path).matches();
    }

    public String resolveLocation(String path) {
        return resolve(tableLocation, path);
    }

    public String resolveContentFile(ContentFile<?> file) {
        return isAbsolute(file.location()) || isLegacyEntry(file)
                ? file.location() : resolve(tableLocation, file.location());
    }

    /** Resolve index keys only; position-delete payloads still compare the original stored file spelling. */
    public String contentFileIdentity(ContentFile<?> owner, String path) {
        String resolved = isAbsolute(path) || isLegacyEntry(owner) ? path : resolve(tableLocation, path);
        if (usesHadoopPaths(resolved)) {
            org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(resolved);
            java.net.URI uri = hadoopPath.toUri();
            if (uri.getScheme() != null && (uri.getAuthority() != null || "file".equals(uri.getScheme()))) {
                return hadoopPath.toString();
            }
            // Resolve legacy roots in their actual default filesystem, through the authenticated factory.
            HadoopInputFile input = (HadoopInputFile) delegate.newInputFile(resolved);
            return hadoopIdentity(input);
        }
        return resolved;
    }

    private boolean usesHadoopPaths(String resolved) {
        FileIO storage = delegate;
        while (storage instanceof Delegating) {
            storage = ((Delegating) storage).delegate();
        }
        return storage instanceof HadoopFileIO || (storage instanceof ResolvingFileIO
                && HadoopFileIO.class.isAssignableFrom(((ResolvingFileIO) storage).ioClass(resolved)));
    }

    private static String hadoopIdentity(HadoopInputFile input) {
        return input.getFileSystem().makeQualified(input.getPath()).toString();
    }

    private boolean isLegacyEntry(ContentFile<?> file) {
        String manifest = file.manifestLocation();
        // Encoding alone is insufficient: the SDK can also write a V4 manifest using Avro.
        return manifest != null && FileFormat.fromFileName(manifest) == FileFormat.AVRO
                && versions().get(manifest) < 4;
    }

    private synchronized LoadingCache<String, Integer> versions() {
        if (manifestVersions == null) {
            // Keep only small version numbers; never serialize a query's cache into every metadata task.
            manifestVersions = Caffeine.newBuilder().maximumSize(256).build(this::readManifestVersion);
        }
        return manifestVersions;
    }

    private int readManifestVersion(String manifest) {
        MetadataLocation reference = manifest.startsWith("/") ? locations().get(manifest) : null;
        if (manifest.startsWith("/") && reference == null) {
            throw new IllegalStateException("Manifest reference has not been bound: " + manifest);
        }
        String location = reference == null ? resolve(tableLocation, manifest) : reference.location;
        if (reference == null) {
            reference = locations().get(manifest);
        }
        return reference != null && reference.formatVersion != null ? reference.formatVersion
                : readAvroHeader(delegate.newInputFile(location)).version;
    }

    /** Bind provenance even on a parsed-manifest cache hit, where the SDK will not open the manifest again. */
    public void prepareManifest(ManifestFile file) {
        String location = file.path().startsWith("/") ? metadataLocation(file) : resolve(tableLocation, file.path());
        if (file.keyMetadata() != null && FileFormat.fromFileName(file.path()) == FileFormat.AVRO) {
            MetadataLocation known = locations().get(file.path());
            if (known != null && known.formatVersion != null) {
                return;
            }
            // Share one header read per path without holding a hash-bin lock across remote I/O.
            String path = file.path();
            ConcurrentMap<String, FutureTask<Void>> reads = manifestReads();
            FutureTask<Void> task = new FutureTask<>(() -> {
                MetadataLocation bound = locations().get(path);
                // The previous owner may have published and retired between lookup and insertion.
                if (bound == null || bound.formatVersion == null) {
                    int version = readAvroHeader(delegate.newInputFile(DorisRelocatedFiles.at(file, location))).version;
                    locations().put(path, new MetadataLocation(location, file.snapshotId(), version));
                }
                return null;
            });
            FutureTask<Void> active = reads.putIfAbsent(path, task);
            try {
                if (active == null) {
                    active = task;
                    task.run();
                }
                active.get();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted waiting for manifest header", interrupted);
            } catch (ExecutionException failure) {
                Throwable cause = failure.getCause();
                if (cause instanceof RuntimeException) {
                    throw (RuntimeException) cause;
                }
                if (cause instanceof Error) {
                    throw (Error) cause;
                }
                throw new IllegalStateException(cause);
            } finally {
                // An interrupted waiter must not retire another scan's in-flight read.
                if (active.isDone()) {
                    reads.remove(path, active);
                }
            }
        }
    }

    private synchronized ConcurrentMap<String, FutureTask<Void>> manifestReads() {
        if (manifestReads == null) {
            manifestReads = new ConcurrentHashMap<>();
        }
        return manifestReads;
    }

    /** A cached-only prefetch probe runs under its queue lock and must never bind provenance through I/O. */
    public boolean isManifestPrepared(ManifestFile file) {
        if (!file.path().startsWith("/")) {
            return true;
        }
        MetadataLocation bound = locations().get(file.path());
        return bound != null && Objects.equals(bound.snapshotId, file.snapshotId());
    }

    private synchronized ConcurrentMap<String, MetadataLocation> locations() {
        if (metadataLocations == null) {
            // Query-owned provenance, not a cross-query cache. Retain only ambiguous slash-leading references.
            metadataLocations = new ConcurrentHashMap<>(taskLocations);
        }
        return metadataLocations;
    }

    private String remember(String path, String location, Long snapshotId) {
        MetadataLocation previous = locations().putIfAbsent(path, new MetadataLocation(location, snapshotId));
        if (previous != null && !previous.location.equals(location)) {
            throw new IllegalArgumentException("Ambiguous legacy and V4 metadata reference: " + path);
        }
        return location;
    }

    /** Resolve producer provenance without exposing a catalog snapshot's cached manifest descriptors. */
    public interface ManifestListLookup {
        ManifestListFile manifestList(long snapshotId);

        Iterable<Snapshot> availableSnapshots();

        Map<String, Long> latestListProducers(boolean hadoop);
    }

    private synchronized LoadingCache<Long, MetadataHeader> snapshots() {
        if (snapshotHeaders == null) {
            snapshotHeaders = Caffeine.newBuilder().maximumSize(256).build(id -> {
                if (metadata instanceof ManifestListLookup) {
                    ManifestListFile list = ((ManifestListLookup) metadata).manifestList(id);
                    return list == null ? null : snapshotHeader(list, id);
                }
                Snapshot snapshot = metadata == null ? null : metadata.snapshot(id);
                String path = snapshot == null ? null : snapshot.manifestListLocation();
                return path == null ? null : snapshotHeader(DorisRelocatedFiles.manifestList(snapshot), id);
            });
        }
        return snapshotHeaders;
    }

    private MetadataHeader snapshotHeader(ManifestListFile file, long snapshotId) {
        String path = file.location();
        String relative = hasBase() || isAbsolute(path) ? resolve(tableLocation, path) : null;
        MetadataHeader header = null;
        RuntimeException nonAvroCandidate = null;
        try {
            if (relative != null && (!path.startsWith("/") || file.encryptionKeyID() == null
                    || (!hasLaterListProducer(path, snapshotId) && checkEncryptedManifestHeader(relative)))) {
                header = existingAvroHeader(file, relative);
            }
        } catch (RuntimeException failure) {
            if (!path.startsWith("/") || !(failure instanceof MetadataFormatMismatch
                    || (failure instanceof RuntimeIOException
                    && failure.getCause() instanceof InvalidAvroMagicException))) {
                throw failure;
            }
            nonAvroCandidate = failure;
        }
        if (header != null && Objects.equals(header.snapshotId, snapshotId)) {
            // Producer probes for inherited manifests must not rebind the selected scan's list.
            return header;
        }
        if (path.startsWith("/")) {
            header = existingAvroHeader(file, path);
            // Only a matching legacy producer proves that non-Avro bytes belong to an unrelated candidate.
            if (header != null && Objects.equals(header.snapshotId, snapshotId)
                    && (nonAvroCandidate == null || (header.version >= 1 && header.version < 4))) {
                return header;
            }
        }
        if (nonAvroCandidate != null) {
            throw nonAvroCandidate;
        }
        throw new NotFoundException("Cannot find manifest list for snapshot %s: %s", snapshotId, path);
    }

    private boolean hasLaterListProducer(String path, long snapshotId) {
        if (metadata == null) {
            return false;
        }
        Snapshot current = metadata.currentSnapshot();
        if (current != null && current.snapshotId() == snapshotId
                && current.sequenceNumber() == metadata.lastSequenceNumber()) {
            return false;
        }
        // A V4 upgrade is monotonic. Of two retained producers with the same spelling only the
        // newer one can own the relative object. Never try the legacy key on its ciphertext.
        // HDFS can also sit behind the SDK's opaque EncryptingFileIO.
        boolean hadoop = tableLocation.regionMatches(true, 0, "hdfs:", 0, 5) || usesHadoopPaths(tableLocation);
        return listProducers.latest(metadata, hadoop).getOrDefault(path, snapshotId) != snapshotId;
    }

    // Share one lazy index across snapshot views. Rebuilding it per list makes history scans quadratic.
    private static final class ListProducers {
        private Map<String, Long> latest;

        synchronized Map<String, Long> latest(TableMetadata metadata, boolean hadoop) {
            if (latest == null) {
                latest = metadata instanceof ManifestListLookup lookup
                        ? lookup.latestListProducers(hadoop) : indexListProducers(metadata, hadoop);
            }
            return latest;
        }
    }

    public static Map<String, Long> indexListProducers(TableMetadata metadata, boolean hadoop) {
        Map<String, Long> latest = new HashMap<>();
        String prefix = metadata.location() + "/";
        for (Snapshot snapshot : metadata.snapshots()) {
            String path = snapshot.manifestListLocation();
            if (path != null && path.startsWith(prefix)) {
                path = path.substring(prefix.length());
            }
            // Hadoop collapses the separator at the table boundary. Native object stores preserve it.
            if (hadoop && path != null && !isAbsolute(path) && !path.startsWith("/")) {
                path = "/" + path;
            }
            if (path != null && path.startsWith("/")) {
                latest.merge(path, snapshot.snapshotId(), (a, b) ->
                        metadata.snapshot(a).sequenceNumber() > metadata.snapshot(b).sequenceNumber() ? a : b);
            }
        }
        return latest;
    }

    private boolean checkEncryptedManifestHeader(String location) {
        try {
            InputFile raw = delegate.newInputFile(location);
            if (!raw.exists()) {
                return false;
            }
            // Namespace collisions can fail in AGS1 before Avro opens. Inspect only the public header;
            // valid AGS1 followed by truncation or a bad tag must still fail rather than probe another file.
            if (raw.getLength() < 8) {
                throw new MetadataFormatMismatch();
            }
            try (org.apache.iceberg.io.SeekableInputStream input = raw.newStream()) {
                byte[] header = input.readNBytes(8);
                if (header.length != 8) {
                    throw new IOException("Cannot read encrypted manifest header");
                }
                if (header[0] != 'A' || header[1] != 'G' || header[2] != 'S' || header[3] != '1'
                        || header[4] != 0 || header[5] != 0 || header[6] != 16 || header[7] != 0) {
                    throw new MetadataFormatMismatch();
                }
            }
            return true;
        } catch (NotFoundException | FileNotFoundException missing) {
            // S3A may defer the first GET until read. Never reopen a vanished relative candidate,
            // and let permission, truncation and authentication failures remain terminal.
            return false;
        } catch (IOException failure) {
            throw new RuntimeIOException(failure, "Cannot read encrypted manifest header");
        }
    }

    private static final class MetadataFormatMismatch extends IllegalArgumentException {
        private MetadataFormatMismatch() {
            super("Encrypted manifest candidate has an incompatible stream header");
        }
    }

    private String metadataLocation(ManifestFile file) {
        String path = file.path();
        MetadataLocation bound = locations().get(path);
        if (bound != null && Objects.equals(bound.snapshotId, file.snapshotId())) {
            return bound.location;
        }
        MetadataHeader source = file.snapshotId() == null ? null : snapshots().get(file.snapshotId());
        String relative = hasBase() ? resolve(tableLocation, path) : null;
        // A retained producer proves the namespace. Existence alone never identifies a manifest.
        if (source != null && source.version < 4) {
            return remember(path, matchingManifest(path, file), file.snapshotId());
        }
        if (source != null && !source.location.startsWith("/")) {
            return remember(path, matchingManifest(relative, file), file.snapshotId());
        }
        InputFile relativeInput = relative == null ? null : existingInput(relative);
        InputFile rootedInput;
        try {
            // Object-store FileIOs may reject a filesystem-root spelling at the factory boundary.
            rootedInput = delegate.newInputFile(path);
        } catch (IllegalArgumentException | NotFoundException unsupportedRoot) {
            rootedInput = null;
        }
        if (rootedInput != null && !rootedInput.exists()) {
            rootedInput = null;
        }
        boolean relativeMatches = relativeInput != null && relativeInput.getLength() == file.length();
        boolean rootedMatches = rootedInput != null && rootedInput.getLength() == file.length();
        // After expiry, the immutable descriptor is the remaining evidence; never guess between two matches.
        if (relativeMatches && rootedMatches) {
            // Hadoop roots and qualified paths can alias one object; ambiguity requires distinct identities.
            if (relativeInput instanceof HadoopInputFile && rootedInput instanceof HadoopInputFile
                    && hadoopIdentity((HadoopInputFile) relativeInput)
                            .equals(hadoopIdentity((HadoopInputFile) rootedInput))) {
                return remember(path, relative, file.snapshotId());
            }
            throw new IllegalArgumentException("Ambiguous legacy and V4 manifest reference: " + path);
        }
        if (relativeMatches || rootedMatches) {
            return remember(path, relativeMatches ? relative : path, file.snapshotId());
        }
        if (relativeInput != null || rootedInput != null) {
            throw new IllegalArgumentException("Manifest length does not match its descriptor: " + path);
        }
        if (relative == null) {
            resolve(tableLocation, path);
        }
        throw new NotFoundException("Cannot find manifest at %s or retained rooted location %s", relative, path);
    }

    private String matchingManifest(String location, ManifestFile file) {
        InputFile input = existingInput(location);
        if (input == null) {
            throw new NotFoundException("Cannot find manifest: %s", location);
        }
        if (input.getLength() != file.length()) {
            throw new IllegalArgumentException("Manifest length does not match its descriptor: " + location);
        }
        return location;
    }

    private boolean hasBase() {
        return tableLocation != null && !tableLocation.isEmpty();
    }

    private InputFile existingInput(String location) {
        try {
            InputFile input = delegate.newInputFile(location);
            return input.exists() ? input : null;
        } catch (NotFoundException missing) {
            return null;
        }
    }

    private MetadataHeader existingAvroHeader(ManifestListFile file, String location) {
        try {
            // A list's encryption key is resolved through its snapshot, including legacy producers.
            InputFile input = delegate.newInputFile(DorisRelocatedFiles.at(file, location));
            return input.exists() ? readAvroHeader(input) : null;
        } catch (NotFoundException missing) {
            return null;
        } catch (RuntimeIOException failure) {
            // A typed Avro read can issue its first GET after the public header probe succeeded.
            if (failure.getCause() instanceof FileNotFoundException) {
                return null;
            }
            throw failure;
        }
    }

    private static MetadataHeader readAvroHeader(InputFile input) {
        try {
            Map<String, String> metadata;
            // A first-block failure may occur before Avro registers its reader for cleanup.
            try (IcebergAvroInputFile owned = new IcebergAvroInputFile(input);
                    CloseableIterable<?> header = InternalData.read(FileFormat.AVRO, owned)
                            .project(new Schema()).build()) {
                metadata = ((AvroIterable<?>) header).getMetadata();
            }
            String snapshot = metadata.get("snapshot-id");
            return new MetadataHeader(Integer.parseInt(metadata.getOrDefault("format-version", "1")),
                    snapshot == null || snapshot.equals("null") ? null : Long.valueOf(snapshot), input.location());
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to read Iceberg metadata header", failure);
        }
    }

    private static final class MetadataHeader {
        private final int version;
        private final Long snapshotId;
        private final String location;

        private MetadataHeader(int version, Long snapshotId, String location) {
            this.version = version;
            this.snapshotId = snapshotId;
            this.location = location;
        }
    }

    private static final class MetadataLocation implements Serializable {
        private static final long serialVersionUID = 1L;
        private final String location;
        private final Long snapshotId;
        private final Integer formatVersion;

        private MetadataLocation(String location, Long snapshotId) {
            this(location, snapshotId, null);
        }

        private MetadataLocation(String location, Long snapshotId, Integer formatVersion) {
            this.location = location;
            this.snapshotId = snapshotId;
            this.formatVersion = formatVersion;
        }
    }

    @Override
    public InputFile newInputFile(String path) {
        return delegate.newInputFile(inputLocation(path));
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        return delegate.newInputFile(inputLocation(path), length);
    }

    private String inputLocation(String path) {
        if (isSelectedList(path)) {
            return selectedListLocation();
        }
        if (path.startsWith("/")) {
            MetadataLocation bound = locations().get(path);
            if (bound != null) {
                return bound.location;
            }
        }
        if (path.startsWith("/") && metadata != null && path.equals(metadata.metadataFileLocation())) {
            String relative = hasBase() ? resolve(tableLocation, path) : null;
            InputFile candidate = relative == null ? null : existingInput(relative);
            if (candidate != null) {
                return remember(path, relative, null);
            }
            // A catalog may retain a rooted pointer after an upgrade. Existence alone cannot prove
            // that a rooted object belongs to this table or to its frozen metadata generation.
            candidate = existingInput(path);
            if (candidate != null && matchesFrozenMetadata(candidate)) {
                return remember(path, path, null);
            }
            throw new NotFoundException("Cannot find frozen table metadata: %s", path);
        }
        // MANIFESTS also sizes its list through the string overload before opening the typed descriptor.
        if (path.startsWith("/") && metadata != null) {
            Snapshot snapshot = manifestListSnapshot(path);
            if (snapshot != null) {
                MetadataHeader header = snapshotHeader(
                        DorisRelocatedFiles.manifestList(snapshot), snapshot.snapshotId());
                return remember(path, header.location, snapshot.snapshotId());
            }
        }
        return resolve(tableLocation, path);
    }

    /** Keep the selected producer on a scan-local view. Header IO stays lazy until the SDK opens the list. */
    public IcebergV4FileIO forSnapshot(Snapshot snapshot) {
        // Manifest provenance is shared by statement readers, while list selection belongs to this scan.
        IcebergV4FileIO view = withDelegate(delegate);
        view.selectedSnapshot = snapshot;
        return view;
    }

    private boolean isSelectedList(String path) {
        return selectedSnapshot != null && path.equals(selectedSnapshot.manifestListLocation());
    }

    private String selectedListLocation() {
        // The statement-wide path map cannot distinguish the legacy and relative spellings.
        long id = selectedSnapshot.snapshotId();
        MetadataHeader header = metadata == null ? null : snapshots().get(id);
        return header != null ? header.location
                : snapshotHeader(DorisRelocatedFiles.manifestList(selectedSnapshot), id).location;
    }

    private Snapshot manifestListSnapshot(String path) {
        if (metadata == null) {
            return null;
        }
        if (metadata instanceof ManifestListLookup) {
            // The private REST view already contains every ref and any history requested by this read.
            Snapshot known = uniqueManifestList(path, ((ManifestListLookup) metadata).availableSnapshots());
            if (known != null) {
                return known;
            }
        }
        return uniqueManifestList(path, metadata.snapshots());
    }

    private static Snapshot uniqueManifestList(String path, Iterable<Snapshot> snapshots) {
        Snapshot found = null;
        for (Snapshot snapshot : snapshots) {
            if (path.equals(snapshot.manifestListLocation())) {
                // A rooted legacy list and a table-relative v4 list can have identical spellings.
                if (found != null && found.snapshotId() != snapshot.snapshotId()) {
                    throw new IllegalArgumentException("Ambiguous legacy and V4 metadata reference: " + path);
                }
                found = snapshot;
            }
        }
        return found;
    }

    private boolean matchesFrozenMetadata(InputFile candidate) {
        TableMetadata loaded;
        if (candidate.location().contains(".metadata.json")) {
            loaded = TableMetadataParser.read(candidate);
        } else {
            // Catalog-supplied JSON pointers need not follow the SDK's codec-bearing file-name convention.
            try (InputStream input = candidate.newStream()) {
                loaded = TableMetadataParser.fromJson(candidate.location(), JsonUtil.mapper().readTree(input));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        // UUID and snapshot alone cannot distinguish metadata-only schema or property updates.
        return Arrays.equals(metadataDigest(metadata), metadataDigest(loaded));
    }

    private static byte[] metadataDigest(TableMetadata metadata) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            // Stream the SDK encoding: metadata histories must not become additional whole JSON trees/strings.
            try (JsonGenerator json = JsonUtil.factory().createGenerator(
                    new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
                TableMetadataParser.toJson(metadata, json);
            }
            return digest.digest();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    // Relocation must retain typed dispatch: flattening a descriptor to its path discards its key chain.
    // These borrowed adapters leave the logical paths used by position-delete matching unchanged.
    @Override
    public InputFile newInputFile(DataFile file) {
        return delegate.newInputFile(DorisRelocatedFiles.at(file, resolveContentFile(file)));
    }

    @Override
    public InputFile newInputFile(DeleteFile file) {
        return delegate.newInputFile(DorisRelocatedFiles.at(file, resolveContentFile(file)));
    }

    @Override
    public InputFile newInputFile(ManifestFile file) {
        prepareManifest(file);
        if (!file.path().startsWith("/")) {
            return delegate.newInputFile(DorisRelocatedFiles.at(file, resolve(tableLocation, file.path())));
        }
        return delegate.newInputFile(DorisRelocatedFiles.at(file, metadataLocation(file)));
    }

    @Override
    public InputFile newInputFile(ManifestListFile file) {
        String path = file.location();
        if (isSelectedList(path)) {
            return delegate.newInputFile(DorisRelocatedFiles.at(file, selectedListLocation()));
        }
        if (!path.startsWith("/")) {
            return delegate.newInputFile(DorisRelocatedFiles.at(file, resolve(tableLocation, path)));
        }
        MetadataLocation bound = locations().get(path);
        if (bound == null) {
            Snapshot snapshot = manifestListSnapshot(path);
            if (snapshot != null) {
                MetadataHeader header = snapshotHeader(file, snapshot.snapshotId());
                remember(path, header.location, snapshot.snapshotId());
            } else {
                // Directly serialized IO has no table history. Production metadata tasks bind the expected
                // list identity on the FE; standalone readers still validate the candidate's list header.
                String relative = hasBase() ? resolve(tableLocation, path) : null;
                MetadataHeader header = relative == null ? null : existingAvroHeader(file, relative);
                if (header != null && header.snapshotId != null) {
                    remember(path, relative, header.snapshotId);
                } else {
                    header = existingAvroHeader(file, path);
                    if (header == null || header.snapshotId == null) {
                        throw new NotFoundException("Cannot find manifest list: %s", path);
                    }
                    remember(path, path, header.snapshotId);
                }
            }
            bound = locations().get(path);
        }
        return delegate.newInputFile(DorisRelocatedFiles.at(file, bound.location));
    }

    @Override
    public Map<String, String> properties() {
        return delegate.properties();
    }

    @Override
    public OutputFile newOutputFile(String path) {
        throw new UnsupportedOperationException("Iceberg v4 read view is read-only");
    }

    @Override
    public void deleteFile(String path) {
        throw new UnsupportedOperationException("Iceberg v4 read view is read-only");
    }

    @Override
    public void close() {
        // The table lease owns the underlying IO; closing a scan must not close shared catalog clients.
    }
}
