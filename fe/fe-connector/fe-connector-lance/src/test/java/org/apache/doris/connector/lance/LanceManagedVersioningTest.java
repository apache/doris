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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.FragmentMetadata;
import org.lance.FragmentOperation;
import org.lance.Ref;
import org.lance.Version;
import org.lance.WriteParams;
import org.lance.cleanup.CleanupPolicy;

import java.io.IOException;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Opens a namespace-managed Lance table through a REST namespace stub.
 *
 * <p>The stub owns the version list, the way a namespace with managed versioning does:
 * DescribeTable reports {@code managed_versioning=true}, ListTableVersions and
 * DescribeTableVersion answer from a static list, and the dataset itself is a real local Lance
 * dataset with three versions written through the SDK. The test checks that the FE chooses
 * versions by what the namespace records, that a version it does not record, or records
 * somewhere Doris does not read, is unreachable, and that the FE reads the chosen version by URI
 * with the storage options the BE is handed.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class LanceManagedVersioningTest {
    /** The session time zone FOR TIME AS OF values are written and parsed in. */
    private static final ZoneId ZONE = ZoneId.of("Asia/Shanghai");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String BEARER_TOKEN = "managed-test-token";
    private static final String FULL_TABLE = "managed_full";
    private static final String PARTIAL_TABLE = "managed_partial";
    private static final String PLAIN_TABLE = "plain";
    private static final String DECLARED_TABLE = "declared_only";
    private static final String EXPIRED_TABLE = "plain_expired";
    /** Managed, records every version, but reports no commit times. */
    private static final String UNTIMED_TABLE = "managed_untimed";
    /** Managed, records only versions 1 and 2 while storage already holds version 3. */
    private static final String LAGGING_TABLE = "managed_lagging";
    /** Managed; its version 3 manifest is still at the staged path the namespace recorded. */
    private static final String STAGED_TABLE = "managed_staged";
    /** Managed; the namespace records more versions over time. */
    private static final String GROWING_TABLE = "managed_growing";
    /** Managed; DescribeTableVersion fails with a server error for version 2. */
    private static final String FLAKY_TABLE = "managed_flaky";
    /** Managed; DescribeTable returns a table_uri but no location. */
    private static final String NO_LOCATION_TABLE = "managed_no_location";
    /** Managed; DescribeTable returns a location that differs from table_uri. */
    private static final String MISMATCH_TABLE = "managed_mismatch";
    /** Managed; ListTableVersions without a page size returns one version per page with a token. */
    private static final String PAGED_TABLE = "managed_paged";
    /** Managed; the namespace lists no versions on main, and versions 2 and 3 on branch dev. */
    private static final String EMPTY_TABLE = "managed_empty";
    /** Managed; records every main version, but none on the branch storage holds. */
    private static final String UNRECORDED_BRANCH_TABLE = "managed_branch_unrecorded";
    /** Managed; reports a branch it lacks as a missing table (code 4), as Lance's Directory namespace does. */
    private static final String DIRECTORY_ERRORS_TABLE = "managed_directory_errors";
    /** Managed; DescribeTable moves to another dataset once {@link #relocated} is set. */
    private static final String RELOCATED_TABLE = "managed_relocated";
    /** Managed, untimed; its version 1 manifest is still at the staged path the namespace recorded. */
    private static final String STAGED_UNTIMED_TABLE = "managed_staged_untimed";
    /**
     * Managed, untimed; records versions 1 to 3 of the expired dataset, where cleanup kept only 3.
     * Version 1 is recorded at a staged path that no longer exists, version 2 at its canonical path.
     */
    private static final String UNTIMED_EXPIRED_TABLE = "managed_untimed_expired";
    /** Storage-versioned; version 2 of its dataset was removed, versions 1 and 3 remain. */
    private static final String PLAIN_GAP_TABLE = "plain_gap";
    /** Managed; records versions 1 to 3 of the dataset whose version 2 was removed. */
    private static final String MANAGED_GAP_TABLE = "managed_gap";
    /** Managed; the namespace reports the first commit's time for every version, as after a copy. */
    private static final String MISTIMED_TABLE = "managed_mistimed";
    /** Managed; the namespace records version 9 as the head of branch dev, which storage lacks. */
    private static final String MISSING_HEAD_TABLE = "managed_missing_head";
    /** Managed; every DescribeTable vends a new value for {@link #GENERATION_OPTION}, as rotating credentials do. */
    private static final String ROTATING_TABLE = "managed_rotating";
    private static final String GENERATION_OPTION = "doris_test_describe_generation";
    /** The suffix Lance's make_staging_manifest_path appends to a canonical manifest path. */
    private static final String STAGED_SUFFIX = "-3c9d0e1f-2a4b-4c6d-8e0f-1a2b3c4d5e6f";
    private static final String STAGED_ONLY = " cannot be read: the namespace records it at a staged manifest,"
            + " and its canonical manifest, which Doris reads, does not exist (its commit was not finalized,"
            + " or cleanup removed it)";
    /** Managed; records version 3, on main and on dev, at a finalized manifest outside its canonical path. */
    private static final String CUSTOM_MANIFEST_TABLE = "managed_custom_manifest";
    /**
     * Managed, untimed; right after answering a describe with {@link #moveOnDescribe} set, the
     * namespace moves it to {@link #moveTo}.
     */
    private static final String MOVING_TABLE = "managed_moving";
    /**
     * Managed, untimed; time_travel.lance with a fourth version on main and on dev that the namespace
     * records at a staged manifest that was never finalized. Version 3 of main is recorded at its
     * staged manifest too, but was finalized.
     */
    private static final String PENDING_HEAD_TABLE = "managed_pending_head";
    /**
     * Managed; a dataset whose main manifests were all deleted, and whose branch dev (versions 3
     * and 4) a namespace that keeps its own records still records. It records nothing on main.
     */
    private static final String BRANCH_ONLY_TABLE = "managed_branch_only";
    /** A branch of time_travel.lance forked from version 2 with one extra append (row 100). */
    private static final String BRANCH = "dev";
    /** A tag pointing at version 3 of the branch. */
    private static final String BRANCH_TAG = "rel";
    private static final BigInteger U64_MAX = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

    private final List<String> requestPaths = new CopyOnWriteArrayList<>();
    private final List<String> requestQueries = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private String restUri;
    private String datasetUri;
    private String datasetStorePath;
    private List<Version> datasetVersions;
    private long branchVersions;
    private List<Version> branchDatasetVersions;
    private String expiredDatasetUri;
    private String stagedDatasetUri;
    private Path stagedCanonicalManifest;
    private String stagedManifestStorePath;
    private String relocatedDatasetUri;
    private String relocatedStorePath;
    private volatile boolean relocated;
    private String customManifestStorePath;
    private String movingDatasetUri;
    private String movingStorePath;
    private volatile MoveTarget moveTo;
    private volatile boolean moveOnDescribe;
    private volatile boolean moved;
    private final AtomicInteger rotatingDescribes = new AtomicInteger();
    private String stagedUntimedDatasetUri;
    private String stagedUntimedStorePath;
    private String stagedUntimedV1StorePath;
    private Path stagedUntimedV1Canonical;
    private List<Version> stagedUntimedVersions;
    private String gapDatasetUri;
    private String gapStorePath;
    private String branchOnlyDatasetUri;
    private String branchOnlyStorePath;
    private List<Version> gapVersions;
    /** Versions the stub namespace records per managed table; null means storage-versioned. */
    private final Map<String, List<Long>> namespaceVersions = new java.util.concurrent.ConcurrentHashMap<>();

    private Path tempDir;

    @BeforeAll
    void setUp() throws Exception {
        LanceNativeTestSupport.requireNativeLibraries();
        tempDir = Files.createTempDirectory("lance_managed_versioning");
        Path datasetDir = tempDir.resolve("time_travel.lance");
        datasetUri = datasetDir.toUri().toString();
        // Lance's object store addresses local files by their absolute path without the
        // leading slash, which is the form a namespace records in TableVersion.manifest_path.
        datasetStorePath = datasetDir.toAbsolutePath().toString().replaceFirst("^/", "");
        datasetVersions = writeThreeVersions(datasetUri);
        Assertions.assertEquals(3, datasetVersions.size());
        try (BufferAllocator allocator = new RootAllocator();
                Dataset dataset = Dataset.open(datasetUri, allocator)) {
            dataset.tags().create("v2", 2);
            try (Dataset branch = dataset.createBranch(BRANCH, Ref.ofMain(2))) {
                Assertions.assertEquals(2, branch.version());
            }
            appendRows(datasetUri + "/tree/" + BRANCH, allocator, 2, 100, 100);
            // A tag that points into the branch, not at main's version 3.
            dataset.tags().create(BRANCH_TAG, 3, BRANCH);
        }
        branchVersions = 3;
        try (BufferAllocator allocator = new RootAllocator();
                Dataset branch = Dataset.open(datasetUri + "/tree/" + BRANCH, allocator)) {
            branchDatasetVersions = branch.listVersions();
        }
        // A second dataset whose two oldest versions were removed by cleanup, so that an explicit
        // selector can ask for a version that once existed but is no longer readable.
        expiredDatasetUri = tempDir.resolve("expired.lance").toUri().toString();
        writeThreeVersions(expiredDatasetUri);
        try (BufferAllocator allocator = new RootAllocator();
                Dataset dataset = Dataset.open(expiredDatasetUri, allocator)) {
            dataset.cleanupWithPolicy(CleanupPolicy.builder().withBeforeVersion(3)
                    .withDeleteUnverified(true).build());
            Assertions.assertEquals(1, dataset.listVersions().size(), "cleanup must leave only version 3");
        }

        // A third dataset whose version 3 manifest sits at the staged path a namespace records
        // right after a commit, before anything finalizes it to the canonical path.
        Path stagedDir = tempDir.resolve("staged.lance");
        stagedDatasetUri = stagedDir.toUri().toString();
        writeThreeVersions(stagedDatasetUri);
        stagedCanonicalManifest = stagedDir.resolve("_versions")
                .resolve(U64_MAX.subtract(BigInteger.valueOf(3)) + ".manifest");
        Path stagedManifest = stagedDir.resolve("_versions")
                .resolve(stagedCanonicalManifest.getFileName() + "-2f6a1c0e-5b7d-4e1a-9c3b-0d8e7f6a5b4c");
        Files.move(stagedCanonicalManifest, stagedManifest);
        Files.deleteIfExists(stagedDir.resolve("_versions").resolve("latest_version_hint.json"));
        stagedManifestStorePath = stagedManifest.toAbsolutePath().toString().replaceFirst("^/", "");

        // The dataset the relocated table moves to.
        Path relocatedDir = tempDir.resolve("relocated.lance");
        relocatedDatasetUri = relocatedDir.toUri().toString();
        relocatedStorePath = relocatedDir.toAbsolutePath().toString().replaceFirst("^/", "");
        writeThreeVersions(relocatedDatasetUri);

        // A finalized copy of version 3's manifest outside its canonical path.
        Path customManifest = Files.createDirectories(tempDir.resolve("manifests")).resolve("custom.manifest");
        Files.copy(datasetDir.resolve("_versions").resolve(U64_MAX.subtract(BigInteger.valueOf(3)) + ".manifest"),
                customManifest);
        customManifestStorePath = customManifest.toAbsolutePath().toString().replaceFirst("^/", "");

        // The dataset the moving table moves to: time_travel.lance's history plus a fourth version.
        Path movingDir = tempDir.resolve("moving.lance");
        movingDatasetUri = movingDir.toUri().toString();
        movingStorePath = movingDir.toAbsolutePath().toString().replaceFirst("^/", "");
        writeThreeVersions(movingDatasetUri);
        try (BufferAllocator allocator = new RootAllocator()) {
            Assertions.assertEquals(4, appendRows(movingDatasetUri, allocator, 3, 20, 22));
        }

        // A dataset whose oldest version is still staged: storage listings do not show it.
        Path stagedUntimedDir = tempDir.resolve("staged_untimed.lance");
        stagedUntimedDatasetUri = stagedUntimedDir.toUri().toString();
        stagedUntimedStorePath = stagedUntimedDir.toAbsolutePath().toString().replaceFirst("^/", "");
        stagedUntimedVersions = writeThreeVersions(stagedUntimedDatasetUri);
        stagedUntimedV1Canonical = stagedUntimedDir.resolve("_versions")
                .resolve(U64_MAX.subtract(BigInteger.ONE) + ".manifest");
        Path stagedUntimedV1 = stagedUntimedDir.resolve("_versions")
                .resolve(stagedUntimedV1Canonical.getFileName() + "-7c1d2e3f-4a5b-4c6d-8e9f-0a1b2c3d4e5f");
        Files.move(stagedUntimedV1Canonical, stagedUntimedV1);
        stagedUntimedV1StorePath = stagedUntimedV1.toAbsolutePath().toString().replaceFirst("^/", "");

        // A dataset with a hole in its history: cleanup removed version 2 only.
        Path gapDir = tempDir.resolve("gap.lance");
        gapDatasetUri = gapDir.toUri().toString();
        gapStorePath = gapDir.toAbsolutePath().toString().replaceFirst("^/", "");
        gapVersions = writeThreeVersions(gapDatasetUri);
        try (BufferAllocator allocator = new RootAllocator();
                Dataset dataset = Dataset.open(gapDatasetUri, allocator)) {
            dataset.cleanupWithPolicy(CleanupPolicy.builder().withVersions(Collections.singletonList(2L))
                    .withDeleteUnverified(true).build());
            Assertions.assertEquals(Arrays.asList(1L, 3L), dataset.listVersions().stream().map(Version::getId)
                    .collect(java.util.stream.Collectors.toList()), "cleanup must leave versions 1 and 3");
        }

        // A dataset with a branch but no main manifests left.
        Path branchOnlyDir = tempDir.resolve("branch_only.lance");
        branchOnlyDatasetUri = branchOnlyDir.toUri().toString();
        branchOnlyStorePath = branchOnlyDir.toAbsolutePath().toString().replaceFirst("^/", "");
        writeThreeVersions(branchOnlyDatasetUri);
        try (BufferAllocator allocator = new RootAllocator();
                Dataset dataset = Dataset.open(branchOnlyDatasetUri, allocator)) {
            try (Dataset branch = dataset.createBranch(BRANCH, Ref.ofMain(3))) {
                Assertions.assertEquals(3, branch.version());
            }
            Assertions.assertEquals(4, appendRows(branchOnlyDatasetUri + "/tree/" + BRANCH, allocator, 3, 200, 201));
        }
        try (java.util.stream.Stream<Path> mainManifests = Files.list(branchOnlyDir.resolve("_versions"))) {
            for (Path manifest : (Iterable<Path>) mainManifests::iterator) {
                Files.delete(manifest);
            }
        }

        namespaceVersions.put(FULL_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(PARTIAL_TABLE, Arrays.asList(1L, 3L));
        namespaceVersions.put(UNTIMED_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(LAGGING_TABLE, Arrays.asList(1L, 2L));
        namespaceVersions.put(STAGED_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(GROWING_TABLE, Arrays.asList(1L, 2L));
        namespaceVersions.put(FLAKY_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(NO_LOCATION_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(MISMATCH_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(PAGED_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(EMPTY_TABLE, Collections.emptyList());
        namespaceVersions.put(UNRECORDED_BRANCH_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(RELOCATED_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(STAGED_UNTIMED_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(UNTIMED_EXPIRED_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(MANAGED_GAP_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(MISTIMED_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(MISSING_HEAD_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(ROTATING_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(CUSTOM_MANIFEST_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(MOVING_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(PENDING_HEAD_TABLE, Arrays.asList(1L, 2L, 3L, 4L));
        namespaceVersions.put(DIRECTORY_ERRORS_TABLE, Arrays.asList(1L, 2L, 3L));
        namespaceVersions.put(BRANCH_ONLY_TABLE, Collections.emptyList());

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handleRequest);
        server.start();
        restUri = "http://127.0.0.1:" + server.getAddress().getPort() + "/";
    }

    @AfterAll
    void tearDown() throws IOException {
        if (server != null) {
            server.stop(0);
        }
        if (tempDir != null) {
            try (java.util.stream.Stream<Path> paths = Files.walk(tempDir)) {
                paths.sorted(java.util.Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
            }
        }
    }

    @Test
    void managedTableResolvesVersionsThroughNamespace() throws Exception {
        TestCatalog catalog = newCatalog(300, "lance_managed_full");
        try {
            requestPaths.clear();
            LanceTableMetadata latest = catalog.loadTableMetadata("default", FULL_TABLE);
            Assertions.assertTrue(latest.isManagedVersioning());
            Assertions.assertEquals(3, latest.getVersion());
            Assertions.assertEquals(2, latest.getFragments().size());
            Assertions.assertEquals(datasetUri, latest.getDatasetUri());
            Assertions.assertTrue(requestPaths.stream().anyMatch(
                    path -> path.endsWith("/" + FULL_TABLE + "/version/list")),
                    "latest version must come from ListTableVersions: " + requestPaths);

            requestPaths.clear();
            LanceTableMetadata version2 = catalog.loadTableMetadata("default", FULL_TABLE,
                    Optional.of(new TableSnapshot("2", TableSnapshot.VersionType.VERSION)));
            Assertions.assertTrue(version2.isManagedVersioning());
            Assertions.assertEquals(2, version2.getVersion());
            Assertions.assertEquals(1, version2.getFragments().size());
            Assertions.assertTrue(requestPaths.stream().anyMatch(
                    path -> path.endsWith("/" + FULL_TABLE + "/version/describe")),
                    "explicit version must come from DescribeTableVersion: " + requestPaths);

            // FOR TIME AS OF is parsed in the Doris session time zone; format the instant just
            // after the second commit in that zone so the selector resolves to version 2.
            String betweenSecondAndThird = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
                    .withZone(ZONE)
                    .format(datasetVersions.get(1).getDataTime().toInstant().plusMillis(1));
            LanceTableMetadata byTime = catalog.loadTableMetadata("default", FULL_TABLE,
                    Optional.of(new TableSnapshot(betweenSecondAndThird, TableSnapshot.VersionType.TIME)));
            Assertions.assertEquals(2, byTime.getVersion());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void versionMissingFromNamespaceIsReported() {
        TestCatalog catalog = newCatalog(301, "lance_managed_partial");
        try {
            LanceTableMetadata latest = catalog.loadTableMetadata("default", PARTIAL_TABLE);
            Assertions.assertEquals(3, latest.getVersion());
            LanceTableMetadata version1 = catalog.loadTableMetadata("default", PARTIAL_TABLE,
                    Optional.of(new TableSnapshot("1", TableSnapshot.VersionType.VERSION)));
            Assertions.assertEquals(1, version1.getVersion());
            Assertions.assertTrue(version1.getFragments().isEmpty());

            // Version 2 exists in storage, but the namespace does not record it.
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PARTIAL_TABLE,
                            Optional.of(new TableSnapshot("2", TableSnapshot.VersionType.VERSION))));
            Assertions.assertEquals(
                    "Lance version 2 of default." + PARTIAL_TABLE + " was not found in the namespace",
                    exception.getMessage());

            // FOR TIME AS OF selects among the versions the namespace records, by their manifest
            // commit times. The namespace no longer records version 2, which held the state after
            // the second commit, so that instant fails instead of reading version 1, as it does
            // after cleanup removed a version; an instant after the third commit selects version 3.
            requestPaths.clear();
            String betweenSecondAndThird = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
                    .withZone(ZONE)
                    .format(datasetVersions.get(1).getDataTime().toInstant().plusMillis(1));
            RuntimeException dropped = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PARTIAL_TABLE,
                            Optional.of(new TableSnapshot(betweenSecondAndThird, TableSnapshot.VersionType.TIME))));
            Assertions.assertEquals("Lance cannot resolve FOR TIME AS OF '" + betweenSecondAndThird + "' on default."
                    + PARTIAL_TABLE + ": version 2, which may hold the state at that time, no longer exists",
                    dropped.getMessage());
            Assertions.assertTrue(requestPaths.stream().anyMatch(
                    path -> path.endsWith("/" + PARTIAL_TABLE + "/version/list")),
                    "time travel must list the versions the namespace records: " + requestPaths);
            Assertions.assertEquals(3, catalog.loadTableMetadata("default", PARTIAL_TABLE,
                    Optional.of(new TableSnapshot(timeAfter(datasetVersions.get(2)), TableSnapshot.VersionType.TIME)))
                    .getVersion());

            // A namespace that lists versions without commit times resolves the same way: Doris
            // only reads the commit times the manifests record.
            LanceTableMetadata untimed = catalog.loadTableMetadata("default", UNTIMED_TABLE,
                    Optional.of(new TableSnapshot(betweenSecondAndThird, TableSnapshot.VersionType.TIME)));
            Assertions.assertEquals(2, untimed.getVersion());
            Assertions.assertTrue(untimed.isManagedVersioning());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void storageVersionedTableStillOpensByUri() {
        TestCatalog catalog = newCatalog(302, "lance_managed_plain");
        try {
            requestPaths.clear();
            LanceTableMetadata latest = catalog.loadTableMetadata("default", PLAIN_TABLE);
            Assertions.assertFalse(latest.isManagedVersioning());
            Assertions.assertEquals(3, latest.getVersion());
            Assertions.assertTrue(requestPaths.stream().noneMatch(path -> path.contains("/version/")),
                    "a storage-versioned table must not consult namespace versions: " + requestPaths);

            // Version 2 is not recorded by the namespace either, but this table does not ask it.
            LanceTableMetadata version2 = catalog.loadTableMetadata("default", PLAIN_TABLE,
                    Optional.of(new TableSnapshot("2", TableSnapshot.VersionType.VERSION)));
            Assertions.assertEquals(2, version2.getVersion());

            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PLAIN_TABLE,
                            Optional.of(new TableSnapshot("99", TableSnapshot.VersionType.VERSION))));
            Assertions.assertEquals("Lance version 99 of default." + PLAIN_TABLE + " was not found",
                    exception.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void latestVersionComesFromNamespaceNotStorage() {
        TestCatalog catalog = newCatalog(305, "lance_managed_lagging");
        try {
            // Storage holds version 3, but the namespace has recorded only up to version 2, so
            // the table's latest version, by number and by time, is 2.
            LanceTableMetadata latest = catalog.loadTableMetadata("default", LAGGING_TABLE);
            Assertions.assertEquals(2, latest.getVersion());
            Assertions.assertEquals(1, latest.getFragments().size());
            String afterThirdCommit = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
                    .withZone(ZONE)
                    .format(datasetVersions.get(2).getDataTime().toInstant().plusMillis(1));
            LanceTableMetadata byTime = catalog.loadTableMetadata("default", LAGGING_TABLE,
                    Optional.of(new TableSnapshot(afterThirdCommit, TableSnapshot.VersionType.TIME)));
            Assertions.assertEquals(2, byTime.getVersion());
            RuntimeException ahead = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", LAGGING_TABLE,
                            Optional.of(new TableSnapshot("3", TableSnapshot.VersionType.VERSION))));
            Assertions.assertEquals("Lance version 3 of default." + LAGGING_TABLE + " was not found in the namespace",
                    ahead.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    /**
     * The namespace records version 3 at a staged manifest that was never copied to its canonical
     * path: its commit reserved the version but did not finish. Doris reads a version at its
     * canonical path, as the BE does, and does not finish another writer's commit, so the table
     * and version 3 fail to read while version 2 still reads, and storage is left as it was.
     */
    @Test
    void unfinalizedHeadCannotBeRead() {
        Assertions.assertFalse(Files.exists(stagedCanonicalManifest), "fixture must start with a staged manifest");
        TestCatalog catalog = newCatalog(306, "lance_managed_staged");
        try {
            String pending = "Lance version 3 of default." + STAGED_TABLE + STAGED_ONLY;
            RuntimeException latest = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", STAGED_TABLE));
            Assertions.assertEquals(pending, latest.getMessage());
            RuntimeException byVersion = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", STAGED_TABLE,
                            Optional.of(new TableSnapshot("3", TableSnapshot.VersionType.VERSION))));
            Assertions.assertEquals(pending, byVersion.getMessage());
            Assertions.assertEquals(2, catalog.loadTableMetadata("default", STAGED_TABLE,
                    Optional.of(new TableSnapshot("2", TableSnapshot.VersionType.VERSION))).getVersion());
        } finally {
            catalog.onClose();
        }
        Assertions.assertFalse(Files.exists(stagedCanonicalManifest), "a read must not finalize another commit");
    }

    /**
     * The newest version of main and of dev was reserved but not finalized. Reads of that version
     * fail, and so does FOR TIME AS OF, since its commit time is unknown and it may be the answer.
     * Older versions still read, on main and inside dev, including main's version 3, which the
     * namespace records at its staged manifest after it was finalized.
     */
    @Test
    void unfinalizedHeadsLeaveOlderVersionsReadable() {
        TestCatalog catalog = newCatalog(326, "lance_managed_pending_head");
        try {
            RuntimeException latest = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PENDING_HEAD_TABLE));
            Assertions.assertEquals("Lance version 4 of default." + PENDING_HEAD_TABLE + STAGED_ONLY,
                    latest.getMessage());
            RuntimeException byTime = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PENDING_HEAD_TABLE,
                            Optional.of(new TableSnapshot("2100-01-01 00:00:00", TableSnapshot.VersionType.TIME))));
            Assertions.assertEquals("Lance cannot resolve FOR TIME AS OF '2100-01-01 00:00:00' on default."
                    + PENDING_HEAD_TABLE + ": version 4, which may hold the state at that time," + STAGED_ONLY,
                    byTime.getMessage());
            Assertions.assertEquals(3, catalog.loadTableMetadata("default", PENDING_HEAD_TABLE,
                    Optional.of(new TableSnapshot("3", TableSnapshot.VersionType.VERSION))).getVersion());

            RuntimeException devLatest = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PENDING_HEAD_TABLE,
                            branch(BRANCH, Optional.empty())));
            Assertions.assertEquals("Lance version 4 of default." + PENDING_HEAD_TABLE + "@" + BRANCH + STAGED_ONLY,
                    devLatest.getMessage());
            LanceTableMetadata dev3 = catalog.loadTableMetadata("default", PENDING_HEAD_TABLE,
                    branch(BRANCH, Optional.of(new TableSnapshot("3",
                            TableSnapshot.VersionType.VERSION))));
            Assertions.assertEquals(3, dev3.getVersion());
            Assertions.assertEquals(datasetUri + "/tree/" + BRANCH, dev3.getDatasetUri());
            RuntimeException dev9 = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PENDING_HEAD_TABLE,
                            branch(BRANCH, Optional.of(new TableSnapshot("9",
                                    TableSnapshot.VersionType.VERSION)))));
            Assertions.assertEquals("Lance version 9 of default." + PENDING_HEAD_TABLE + "@" + BRANCH
                    + " was not found in the namespace", dev9.getMessage());
            // FOR TIME AS OF on the branch fails the way it does on main.
            RuntimeException devByTime = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PENDING_HEAD_TABLE,
                            branch(BRANCH, Optional.of(new TableSnapshot("2100-01-01 00:00:00",
                                    TableSnapshot.VersionType.TIME)))));
            Assertions.assertEquals("Lance cannot resolve FOR TIME AS OF '2100-01-01 00:00:00' on default."
                    + PENDING_HEAD_TABLE + "@" + BRANCH + ": version 4, which may hold the state at that time,"
                    + STAGED_ONLY, devByTime.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void namespaceVersionsAreNotPinnedByTheAccessCache() {
        TestCatalog catalog = newCatalog(307, "lance_managed_growing");
        try {
            // The version is resolved through the namespace on every read.
            Assertions.assertEquals(2, catalog.loadTableMetadata("default", GROWING_TABLE).getVersion());
            namespaceVersions.put(GROWING_TABLE, Arrays.asList(1L, 2L, 3L));
            Assertions.assertEquals(3, catalog.loadTableMetadata("default", GROWING_TABLE).getVersion());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void namespaceFailureIsNotReportedAsMissingVersion() {
        TestCatalog catalog = newCatalog(308, "lance_managed_flaky");
        try {
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", FLAKY_TABLE,
                            Optional.of(new TableSnapshot("2", TableSnapshot.VersionType.VERSION))));
            Assertions.assertTrue(failure.getMessage().startsWith(
                    "Failed to load Lance table metadata for default." + FLAKY_TABLE + ": "), failure.getMessage());
            Assertions.assertFalse(failure.getMessage().contains("was not found"), failure.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void managedTableRequiresConsistentLocation() {
        TestCatalog catalog = newCatalog(309, "lance_managed_location");
        try {
            RuntimeException noLocation = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", NO_LOCATION_TABLE));
            Assertions.assertTrue(noLocation.getMessage().contains(
                    "returned no location for managed table"), noLocation.getMessage());
            RuntimeException mismatch = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", MISMATCH_TABLE));
            Assertions.assertTrue(mismatch.getMessage().contains(
                    "table_uri that differs from location"), mismatch.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void tagSelectorsResolveToVersions() {
        TestCatalog catalog = newCatalog(310, "lance_managed_tags");
        try {
            // Storage-versioned: the tag lives in the dataset's _refs/tags/.
            Assertions.assertEquals(2, catalog.loadTableMetadata("default", PLAIN_TABLE,
                    LanceRefSelector.tag("v2")).getVersion());
            RuntimeException plainMissing = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PLAIN_TABLE, LanceRefSelector.tag("nope")));
            Assertions.assertEquals("Lance tag 'nope' of default." + PLAIN_TABLE + " was not found",
                    plainMissing.getMessage());

            // Managed: tags live in the same _refs/tags/, and the namespace must record the
            // version the tag points at, as for an explicit one.
            requestPaths.clear();
            LanceTableMetadata managed = catalog.loadTableMetadata("default", FULL_TABLE, LanceRefSelector.tag("v2"));
            Assertions.assertEquals(2, managed.getVersion());
            Assertions.assertTrue(managed.isManagedVersioning());
            Assertions.assertTrue(requestPaths.stream().anyMatch(
                    path -> path.endsWith("/" + FULL_TABLE + "/version/describe")), requestPaths.toString());
            RuntimeException managedMissing = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", FULL_TABLE, LanceRefSelector.tag("nope")));
            Assertions.assertEquals("Lance tag 'nope' of default." + FULL_TABLE + " was not found",
                    managedMissing.getMessage());
            // A tag that points at a version the namespace no longer records.
            RuntimeException dropped = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PARTIAL_TABLE, LanceRefSelector.tag("v2")));
            Assertions.assertEquals("Lance version 2 of default." + PARTIAL_TABLE
                    + " (tag 'v2') was not found in the namespace", dropped.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void branchSelectorsOpenTheBranchChain() {
        TestCatalog catalog = newCatalog(311, "lance_managed_branches");
        try {
            // Storage-versioned: the branch is another manifest chain under <table>/tree/<branch>,
            // which is what the BE receives as the dataset URI.
            LanceTableMetadata dev = catalog.loadTableMetadata("default", PLAIN_TABLE,
                    branch(BRANCH, Optional.empty()));
            Assertions.assertEquals(3, dev.getVersion());
            Assertions.assertEquals(2, dev.getFragments().size());
            Assertions.assertEquals(Optional.of(BRANCH), dev.getBranch());
            Assertions.assertTrue(dev.getDatasetUri().endsWith("/tree/" + BRANCH), dev.getDatasetUri());
            LanceTableMetadata devV2 = catalog.loadTableMetadata("default", PLAIN_TABLE, branch(
                    BRANCH, Optional.of(new TableSnapshot("2", TableSnapshot.VersionType.VERSION))));
            Assertions.assertEquals(2, devV2.getVersion());
            Assertions.assertEquals(1, devV2.getFragments().size());
            RuntimeException missing = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PLAIN_TABLE,
                            branch("nope", Optional.empty())));
            Assertions.assertEquals("Lance branch 'nope' of default." + PLAIN_TABLE + " was not found",
                    missing.getMessage());
            RuntimeException missingVersion = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PLAIN_TABLE, branch(
                            BRANCH, Optional.of(new TableSnapshot("9", TableSnapshot.VersionType.VERSION)))));
            Assertions.assertEquals("Lance version 9 of default." + PLAIN_TABLE + "@" + BRANCH + " was not found",
                    missingVersion.getMessage());

            // Managed: the namespace records the branch's versions, and Doris asks it with the
            // branch name.
            requestQueries.clear();
            LanceTableMetadata managedDev = catalog.loadTableMetadata("default", FULL_TABLE,
                    branch(BRANCH, Optional.empty()));
            Assertions.assertEquals(3, managedDev.getVersion());
            Assertions.assertTrue(managedDev.isManagedVersioning());
            Assertions.assertTrue(requestQueries.stream().anyMatch(q -> q.contains("branch=" + BRANCH)),
                    "the namespace must be asked for the branch: " + requestQueries);
            RuntimeException managedMissing = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", FULL_TABLE,
                            branch("nope", Optional.empty())));
            // The namespace itself reports the branch missing, since the branch head comes from it.
            Assertions.assertEquals("Lance branch 'nope' of default." + FULL_TABLE + " was not found in the namespace",
                    managedMissing.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    /**
     * A managed branch is opened by a URI Doris joins ({@code <table>/tree/<branch>}), and its recorded manifest
     * paths are checked against paths joined the same way, so a name Lance itself rejects is refused before the
     * namespace is asked for the branch's versions, whatever the branch selects. A storage-versioned table checks
     * the branch out through Lance, which rejects such a name itself.
     */
    @Test
    void branchNamesLanceRejectsAreRefusedBeforeTheNamespaceIsAsked() {
        TestCatalog catalog = newCatalog(329, "lance_managed_branch_names");
        try {
            assertInvalidManagedBranch(catalog, "/" + BRANCH, Optional.empty());
            assertInvalidManagedBranch(catalog, BRANCH + "/",
                    Optional.of(new TableSnapshot("3", TableSnapshot.VersionType.VERSION)));
            assertInvalidManagedBranch(catalog, "../../" + PLAIN_TABLE,
                    Optional.of(new TableSnapshot("2100-01-01 00:00:00", TableSnapshot.VersionType.TIME)));

            RuntimeException plain = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PLAIN_TABLE, branch("/" + BRANCH, Optional.empty())));
            Assertions.assertTrue(plain.getMessage().contains("Branch name cannot start or end with a '/'"),
                    plain.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    private void assertInvalidManagedBranch(TestCatalog catalog, String name, Optional<TableSnapshot> snapshot) {
        requestPaths.clear();
        RuntimeException invalid = Assertions.assertThrows(RuntimeException.class,
                () -> catalog.loadTableMetadata("default", FULL_TABLE, branch(name, snapshot)));
        Assertions.assertTrue(invalid.getMessage().startsWith("Invalid Lance branch name '" + name + "'"),
                invalid.getMessage());
        Assertions.assertTrue(requestPaths.stream().noneMatch(path -> path.contains("/version/")),
                "the namespace must not be asked for the versions of an invalid branch: " + requestPaths);
    }

    /**
     * SHOW INDEX and lance_index_entries() inspect the newest manifest in storage, past the versions a managed
     * table's namespace records. The engine refuses REST catalogs before that; the client refuses a managed table
     * as well, as branch-4.2 does, and still inspects a storage-versioned table of the same catalog.
     */
    @Test
    void indexInspectionRefusesNamespaceManagedTables() {
        TestCatalog catalog = newCatalog(330, "lance_managed_index_inspection");
        try {
            String prefix = "Failed to load Lance index metadata for default." + FULL_TABLE + ": ";
            String reason = "Lance index inspection does not support namespace-managed tables";
            DorisConnectorException show = Assertions.assertThrows(DorisConnectorException.class,
                    () -> catalog.client.loadIndexesForShow("default", FULL_TABLE, new LanceMetadataMetrics()));
            Assertions.assertTrue(show.getMessage().startsWith(prefix) && show.getMessage().contains(reason),
                    show.getMessage());
            DorisConnectorException entries = Assertions.assertThrows(DorisConnectorException.class,
                    () -> catalog.client.loadIndexEntries("default", FULL_TABLE, new LanceMetadataMetrics()));
            Assertions.assertTrue(entries.getMessage().startsWith(prefix) && entries.getMessage().contains(reason),
                    entries.getMessage());

            Assertions.assertEquals(Collections.emptyList(),
                    catalog.client.loadIndexesForShow("default", PLAIN_TABLE, new LanceMetadataMetrics()));
            Assertions.assertEquals(Collections.emptyList(),
                    catalog.client.loadIndexEntries("default", PLAIN_TABLE, new LanceMetadataMetrics()));
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void tagOnBranchSelectsTheBranch() {
        TestCatalog catalog = newCatalog(312, "lance_managed_branch_tags");
        try {
            // Storage-versioned: the tag's branch comes from _refs/tags/<tag>.json.
            LanceTableMetadata plain = catalog.loadTableMetadata("default", PLAIN_TABLE,
                    LanceRefSelector.tag(BRANCH_TAG));
            Assertions.assertEquals(3, plain.getVersion());
            Assertions.assertEquals(Optional.of(BRANCH), plain.getBranch());
            Assertions.assertTrue(plain.getDatasetUri().endsWith("/tree/" + BRANCH), plain.getDatasetUri());
            Assertions.assertEquals(2, plain.getFragments().size(), "branch version 3, not main version 3");
            // Managed: the same tag, on the branch the namespace records it for.
            LanceTableMetadata managed = catalog.loadTableMetadata("default", FULL_TABLE,
                    LanceRefSelector.tag(BRANCH_TAG));
            Assertions.assertEquals(3, managed.getVersion());
            Assertions.assertEquals(Optional.of(BRANCH), managed.getBranch());
            Assertions.assertEquals(2, managed.getFragments().size());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void timeTravelInsideBranchUsesBranchCommitTimes() {
        TestCatalog catalog = newCatalog(313, "lance_managed_branch_time");
        try {
            // Between the branch's version 2 (the fork point) and its own version 3.
            String betweenBranchCommits = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
                    .withZone(ZONE)
                    .format(branchDatasetVersions.stream().filter(v -> v.getId() == 3).findFirst()
                            .orElseThrow(() -> new AssertionError("branch must have version 3"))
                            .getDataTime().toInstant().minusMillis(1));
            TableSnapshot time = new TableSnapshot(betweenBranchCommits, TableSnapshot.VersionType.TIME);
            LanceTableMetadata plain = catalog.loadTableMetadata("default", PLAIN_TABLE,
                    branch(BRANCH, Optional.of(time)));
            Assertions.assertEquals(2, plain.getVersion());
            Assertions.assertEquals(Optional.of(BRANCH), plain.getBranch());
            // Managed: the stub lists the branch's versions without commit times, so the times
            // come from the branch manifests, restricted to the versions the namespace lists.
            requestQueries.clear();
            LanceTableMetadata managed = catalog.loadTableMetadata("default", FULL_TABLE,
                    branch(BRANCH, Optional.of(time)));
            Assertions.assertEquals(2, managed.getVersion());
            Assertions.assertTrue(requestQueries.stream().anyMatch(q -> q.contains("branch=" + BRANCH)),
                    requestQueries.toString());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void namespaceVersionsArePagedToTheEnd() {
        TestCatalog catalog = newCatalog(314, "lance_managed_paged");
        try {
            // Version 3 is only on the last page; any early stop or page size would miss it.
            String afterThirdCommit = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
                    .withZone(ZONE)
                    .format(datasetVersions.get(2).getDataTime().toInstant().plusMillis(1));
            requestQueries.clear();
            requestPaths.clear();
            LanceTableMetadata byTime = catalog.loadTableMetadata("default", PAGED_TABLE,
                    Optional.of(new TableSnapshot(afterThirdCommit, TableSnapshot.VersionType.TIME)));
            Assertions.assertEquals(3, byTime.getVersion());
            long pages = requestQueries.stream().filter(q -> q.contains("page_token=")).count();
            Assertions.assertEquals(2, pages, "every page after the first must be requested: " + requestQueries);
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void emptyNamespaceVersionListIsReported() {
        TestCatalog catalog = newCatalog(315, "lance_managed_empty");
        try {
            RuntimeException empty = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", EMPTY_TABLE,
                            Optional.of(new TableSnapshot("2030-01-01 00:00:00", TableSnapshot.VersionType.TIME))));
            Assertions.assertEquals("Lance namespace lists no versions for default." + EMPTY_TABLE,
                    empty.getMessage());
            // Storage still holds three versions, but the namespace published none of them: a
            // plain query, a search and a metadata-only read must not fall back to storage.
            List<Supplier<LanceTableMetadata>> latestReads = Arrays.asList(
                    () -> catalog.loadTableMetadata("default", EMPTY_TABLE),
                    () -> catalog.loadTableMetadataForSearch("default", EMPTY_TABLE),
                    () -> catalog.loadBasicTableMetadata("default", EMPTY_TABLE));
            for (Supplier<LanceTableMetadata> latest : latestReads) {
                RuntimeException unpublished = Assertions.assertThrows(RuntimeException.class, latest::get);
                Assertions.assertEquals("Lance namespace lists no versions for default." + EMPTY_TABLE,
                        unpublished.getMessage());
            }
            // A branch the namespace records reads without any recorded main version: its head
            // comes from the namespace, and the branch is read from its own directory. A tag that
            // points into it is read through main, where the tag file lives.
            LanceTableMetadata branchHead = catalog.loadTableMetadata("default", EMPTY_TABLE,
                    branch(BRANCH, Optional.empty()));
            Assertions.assertEquals(3, branchHead.getVersion());
            Assertions.assertEquals(Optional.of(BRANCH), branchHead.getBranch());
            LanceTableMetadata branchTag = catalog.loadTableMetadata("default", EMPTY_TABLE,
                    LanceRefSelector.tag(BRANCH_TAG));
            Assertions.assertEquals(3, branchTag.getVersion());
            Assertions.assertEquals(Optional.of(BRANCH), branchTag.getBranch());

            // The same for a branch storage holds but the namespace records nothing on. A tag that
            // points into it opens its version explicitly, which the namespace does not record.
            RuntimeException unpublishedBranch = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", UNRECORDED_BRANCH_TABLE,
                            branch(BRANCH, Optional.empty())));
            Assertions.assertEquals("Lance namespace lists no versions for default." + UNRECORDED_BRANCH_TABLE
                    + "@" + BRANCH, unpublishedBranch.getMessage());
            RuntimeException unpublishedTag = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", UNRECORDED_BRANCH_TABLE,
                            LanceRefSelector.tag(BRANCH_TAG)));
            Assertions.assertEquals("Lance version 3 of default." + UNRECORDED_BRANCH_TABLE + "@" + BRANCH + " (tag '"
                    + BRANCH_TAG + "') was not found in the namespace", unpublishedTag.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void relocatedManagedTableIsReadAtItsNewLocation() {
        TestCatalog catalog = newCatalog(318, "lance_managed_relocated");
        try {
            relocated = false;
            Assertions.assertEquals(datasetUri, catalog.loadTableMetadata("default", RELOCATED_TABLE).getDatasetUri());
            // The namespace moves the table. A managed table's access is not cached, so the next
            // read describes the new location, and the metadata handed to the BE names it.
            relocated = true;
            LanceTableMetadata moved = catalog.loadTableMetadata("default", RELOCATED_TABLE);
            Assertions.assertEquals(relocatedDatasetUri, moved.getDatasetUri());
            Assertions.assertEquals(3, moved.getVersion());
            Assertions.assertEquals(relocatedDatasetUri, catalog.loadTableMetadata("default", RELOCATED_TABLE,
                    Optional.of(new TableSnapshot("2", TableSnapshot.VersionType.VERSION))).getDatasetUri());
        } finally {
            relocated = false;
            catalog.onClose();
        }
    }

    /**
     * The namespace moves the table to a dataset one version ahead right after the FE described
     * it, so the versions it lists next are recorded at the new location. The read, which
     * described the old one, would not read their manifests, so it fails and asks for a retry;
     * the retry describes the new location and reads its newest version.
     */
    @Test
    void tableMovedAfterItWasDescribedFailsTheRead() {
        TestCatalog catalog = newCatalog(323, "lance_managed_moving");
        try {
            moveTo = new MoveTarget(movingDatasetUri, movingStorePath, Arrays.asList(1L, 2L, 3L, 4L));
            moveOnDescribe = true;
            RuntimeException moving = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", MOVING_TABLE));
            Assertions.assertTrue(moved, "the namespace must have moved the table during the read");
            Assertions.assertTrue(moving.getMessage().contains("if the table was moved during the query, retry it"),
                    moving.getMessage());
            LanceTableMetadata retried = catalog.loadTableMetadata("default", MOVING_TABLE);
            Assertions.assertEquals(movingDatasetUri, retried.getDatasetUri());
            Assertions.assertEquals(4, retried.getVersion());
            Assertions.assertEquals(9, retried.getRowCount());
        } finally {
            moveOnDescribe = false;
            moved = false;
            namespaceVersions.put(MOVING_TABLE, Arrays.asList(1L, 2L, 3L));
            catalog.onClose();
        }
    }

    /**
     * Doris reads a version at its canonical path, as the BE does, so a version the namespace
     * records at a finalized manifest elsewhere fails the read instead of reading another manifest.
     */
    @Test
    void finalizedManifestOutsideItsCanonicalPathFailsTheRead() {
        TestCatalog catalog = newCatalog(324, "lance_managed_custom_manifest");
        try {
            RuntimeException error = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", CUSTOM_MANIFEST_TABLE));
            Assertions.assertTrue(error.getMessage().contains("Lance namespace records version 3 of default."
                    + CUSTOM_MANIFEST_TABLE + " at manifest '" + customManifestStorePath + "'"), error.getMessage());
            Assertions.assertEquals(2, catalog.loadTableMetadata("default", CUSTOM_MANIFEST_TABLE,
                    Optional.of(new TableSnapshot("2", TableSnapshot.VersionType.VERSION))).getVersion());

            // FOR TIME AS OF compares the commit times of the manifests Doris reads, so every
            // recorded version must be at one of them: even a time before version 3's commit,
            // which would select version 2, fails, since the namespace's version 3 may have been
            // committed at another time.
            String beforeHead = timeAfter(datasetVersions.get(1));
            RuntimeException byTime = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", CUSTOM_MANIFEST_TABLE,
                            Optional.of(new TableSnapshot(beforeHead, TableSnapshot.VersionType.TIME))));
            Assertions.assertTrue(byTime.getMessage().contains("Lance namespace records version 3 of default."
                    + CUSTOM_MANIFEST_TABLE + " at manifest"), byTime.getMessage());

            // The same on a branch.
            RuntimeException devLatest = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", CUSTOM_MANIFEST_TABLE,
                            branch(BRANCH, Optional.empty())));
            Assertions.assertTrue(devLatest.getMessage().contains("Lance namespace records version 3 of default."
                    + CUSTOM_MANIFEST_TABLE + "@" + BRANCH + " at manifest"), devLatest.getMessage());
            String beforeDevHead = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
                    .withZone(ZONE)
                    .format(branchDatasetVersions.stream().filter(v -> v.getId() == 3).findFirst()
                            .orElseThrow(() -> new AssertionError("branch must have version 3"))
                            .getDataTime().toInstant().minusMillis(1));
            RuntimeException devByTime = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", CUSTOM_MANIFEST_TABLE,
                            branch(BRANCH, Optional.of(new TableSnapshot(beforeDevHead,
                                    TableSnapshot.VersionType.TIME)))));
            Assertions.assertTrue(devByTime.getMessage().contains("Lance namespace records version 3 of default."
                    + CUSTOM_MANIFEST_TABLE + "@" + BRANCH + " at manifest"), devByTime.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void beReadsWithTheOptionsOfTheReadsDescribe() {
        TestCatalog catalog = newCatalog(320, "lance_managed_rotating");
        try {
            // Every read of a managed table describes it once (its access is not cached), and the
            // FE and the BE both read with what that describe vends.
            for (int read = 0; read < 2; read++) {
                LanceTableMetadata metadata = catalog.loadTableMetadata("default", ROTATING_TABLE);
                Assertions.assertEquals(3, metadata.getVersion());
                Assertions.assertEquals(String.valueOf(rotatingDescribes.get()),
                        metadata.getLanceStorageOptions().get(GENERATION_OPTION));
            }
            LanceTableMetadata byVersion = catalog.loadTableMetadata("default", ROTATING_TABLE,
                    Optional.of(new TableSnapshot("2", TableSnapshot.VersionType.VERSION)));
            Assertions.assertEquals(String.valueOf(rotatingDescribes.get()),
                    byVersion.getLanceStorageOptions().get(GENERATION_OPTION));
        } finally {
            catalog.onClose();
        }
    }

    /**
     * The namespace records version 1 at a staged manifest while its canonical one is missing: its
     * commit was not finalized, or cleanup removed it, which the record does not tell apart. It
     * cannot be read by version, a time in its range fails like removed history, and the read
     * writes nothing.
     */
    @Test
    void olderVersionRecordedOnlyAsStagedCannotBeRead() {
        Assertions.assertTrue(Files.notExists(stagedUntimedV1Canonical), "fixture must start with version 1 staged");
        TestCatalog catalog = newCatalog(319, "lance_managed_staged_untimed");
        try {
            String betweenFirstAndSecond = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
                    .withZone(ZONE)
                    .format(stagedUntimedVersions.get(0).getDataTime().toInstant().plusMillis(1));
            RuntimeException removed = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", STAGED_UNTIMED_TABLE,
                            Optional.of(new TableSnapshot(betweenFirstAndSecond, TableSnapshot.VersionType.TIME))));
            Assertions.assertEquals("Lance cannot resolve FOR TIME AS OF '" + betweenFirstAndSecond + "' on default."
                    + STAGED_UNTIMED_TABLE + ": version 1, which may hold the state at that time," + STAGED_ONLY,
                    removed.getMessage());
            RuntimeException byVersion = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", STAGED_UNTIMED_TABLE,
                            Optional.of(new TableSnapshot("1", TableSnapshot.VersionType.VERSION))));
            Assertions.assertEquals("Lance version 1 of default." + STAGED_UNTIMED_TABLE + STAGED_ONLY,
                    byVersion.getMessage());
            Assertions.assertEquals(3, catalog.loadTableMetadata("default", STAGED_UNTIMED_TABLE).getVersion());
        } finally {
            catalog.onClose();
        }
        Assertions.assertTrue(Files.notExists(stagedUntimedV1Canonical), "a read must not finalize a manifest");

        // Versions the namespace still records but cleanup removed are missing from storage as
        // well; they stay out of the candidates instead of failing the query.
        TestCatalog expired = newCatalog(320, "lance_managed_untimed_expired");
        try {
            Assertions.assertEquals(3, expired.loadTableMetadata("default", UNTIMED_EXPIRED_TABLE,
                    Optional.of(new TableSnapshot("2100-01-01 00:00:00", TableSnapshot.VersionType.TIME)))
                    .getVersion());
        } finally {
            expired.onClose();
        }
    }

    @Test
    void timeTravelUsesManifestCommitTimes() {
        TestCatalog catalog = newCatalog(321, "lance_managed_manifest_times");
        try {
            // The namespace reports the first commit's time for every version. Manifest commit
            // times decide, as for Lance's own asof, so a time before the second commit is version 1.
            Assertions.assertEquals(1, catalog.loadTableMetadata("default", MISTIMED_TABLE,
                    Optional.of(new TableSnapshot(timeAfter(datasetVersions.get(0)),
                            TableSnapshot.VersionType.TIME))).getVersion());

            // Version 2 was removed, so a time between the first and the third commit has no known
            // state; the query fails instead of reading version 1, for storage and managed tables.
            for (String table : Arrays.asList(PLAIN_GAP_TABLE, MANAGED_GAP_TABLE)) {
                String betweenFirstAndThird = timeAfter(gapVersions.get(1));
                RuntimeException gap = Assertions.assertThrows(RuntimeException.class,
                        () -> catalog.loadTableMetadata("default", table,
                                Optional.of(new TableSnapshot(betweenFirstAndThird, TableSnapshot.VersionType.TIME))));
                Assertions.assertEquals("Lance cannot resolve FOR TIME AS OF '" + betweenFirstAndThird + "' on default."
                        + table + ": version 2, which may hold the state at that time, no longer exists",
                        gap.getMessage());
                Assertions.assertEquals(3, catalog.loadTableMetadata("default", table,
                        Optional.of(new TableSnapshot(timeAfter(gapVersions.get(2)), TableSnapshot.VersionType.TIME)))
                        .getVersion(), table);
            }
        } finally {
            catalog.onClose();
        }
    }

    private static String timeAfter(Version version) {
        return DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZONE)
                .format(version.getDataTime().toInstant().plusMillis(1));
    }

    @Test
    void branchOfACheckedOutUri() {
        String root = "s3://bucket/t.lance";
        Assertions.assertEquals(Optional.empty(), LanceCatalogClient.branchOf(root + "/", root));
        Assertions.assertEquals(Optional.of("feature/x"), LanceCatalogClient.branchOf(root + "/tree/feature/x", root));
        // Lance inserts the branch path before the query string.
        Assertions.assertEquals(Optional.of(BRANCH),
                LanceCatalogClient.branchOf(root + "/tree/" + BRANCH + "?sig=abc", root + "?sig=abc"));
        Assertions.assertEquals(Optional.empty(), LanceCatalogClient.branchOf(root + "?sig=abc", root + "?sig=abc"));
        DorisConnectorException elsewhere = Assertions.assertThrows(DorisConnectorException.class,
                () -> LanceCatalogClient.branchOf("s3://bucket/other.lance?sig=abc", root + "?sig=abc"));
        Assertions.assertFalse(elsewhere.getMessage().contains("sig="), elsewhere.getMessage());
    }

    @Test
    void branchTheNamespaceRecordsIsNotReportedMissing() {
        TestCatalog catalog = newCatalog(322, "lance_managed_missing_head");
        try {
            // The namespace lists versions for dev, so dev exists; its head manifest is missing
            // from storage, which is a missing version, not a missing branch.
            RuntimeException broken = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", MISSING_HEAD_TABLE,
                            branch(BRANCH, Optional.empty())));
            Assertions.assertEquals("Lance version 9 of default." + MISSING_HEAD_TABLE + "@" + BRANCH + " was not found",
                    broken.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void branchMissingFromADirectoryNamespaceIsReported() {
        TestCatalog catalog = newCatalog(327, "lance_managed_directory_errors");
        try {
            // The table was described in the same read, so a missing table from the branch's
            // version request means the branch, whatever the selector.
            String missing = "Lance branch 'nope' of default." + DIRECTORY_ERRORS_TABLE
                    + " was not found in the namespace";
            List<Optional<TableSnapshot>> snapshots = Arrays.asList(Optional.empty(),
                    Optional.of(new TableSnapshot("2", TableSnapshot.VersionType.VERSION)),
                    Optional.of(new TableSnapshot("2100-01-01 00:00:00", TableSnapshot.VersionType.TIME)));
            for (Optional<TableSnapshot> snapshot : snapshots) {
                RuntimeException error = Assertions.assertThrows(RuntimeException.class,
                        () -> catalog.loadTableMetadata("default", DIRECTORY_ERRORS_TABLE,
                                branch("nope", snapshot)));
                Assertions.assertEquals(missing, error.getMessage(), String.valueOf(snapshot));
            }
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void branchReadsWithoutAReadableMainChain() {
        TestCatalog catalog = newCatalog(328, "lance_managed_branch_only");
        try {
            // A branch is read from its own directory, as the BE reads it, so neither a recorded
            // main version nor a main manifest in storage is needed.
            LanceTableMetadata head = catalog.loadTableMetadata("default", BRANCH_ONLY_TABLE,
                    branch(BRANCH, Optional.empty()));
            Assertions.assertEquals(4, head.getVersion());
            Assertions.assertEquals(branchOnlyDatasetUri + "/tree/" + BRANCH, head.getDatasetUri());
            Assertions.assertEquals(3, catalog.loadTableMetadata("default", BRANCH_ONLY_TABLE,
                    branch(BRANCH, Optional.of(new TableSnapshot("3",
                            TableSnapshot.VersionType.VERSION)))).getVersion());
            Assertions.assertEquals(4, catalog.loadTableMetadata("default", BRANCH_ONLY_TABLE,
                    branch(BRANCH, Optional.of(new TableSnapshot("2100-01-01 00:00:00",
                            TableSnapshot.VersionType.TIME)))).getVersion());

            RuntimeException main = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", BRANCH_ONLY_TABLE));
            Assertions.assertEquals("Lance namespace lists no versions for default." + BRANCH_ONLY_TABLE,
                    main.getMessage());
            RuntimeException missing = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", BRANCH_ONLY_TABLE,
                            branch("nope", Optional.empty())));
            Assertions.assertEquals("Lance branch 'nope' of default." + BRANCH_ONLY_TABLE
                    + " was not found in the namespace", missing.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void cleanedUpVersionIsReportedAsNotFound() {
        TestCatalog catalog = newCatalog(304, "lance_managed_expired");
        try {
            LanceTableMetadata latest = catalog.loadTableMetadata("default", EXPIRED_TABLE);
            Assertions.assertEquals(3, latest.getVersion());
            Assertions.assertEquals(3, catalog.loadTableMetadata("default", EXPIRED_TABLE,
                    Optional.of(new TableSnapshot("3", TableSnapshot.VersionType.VERSION))).getVersion());

            // Version 1 was committed and later removed by cleanup: same error as a version that
            // never existed, without the storage path of the missing manifest.
            RuntimeException expired = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", EXPIRED_TABLE,
                            Optional.of(new TableSnapshot("1", TableSnapshot.VersionType.VERSION))));
            Assertions.assertEquals("Lance version 1 of default." + EXPIRED_TABLE + " was not found",
                    expired.getMessage());
            Assertions.assertFalse(String.valueOf(expired.getCause().getMessage()).contains(tempDir.toString()),
                    String.valueOf(expired.getCause().getMessage()));

            // FOR TIME AS OF only sees the versions that still exist, so a time before the
            // surviving version has nothing to select.
            RuntimeException tooEarly = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", EXPIRED_TABLE,
                            Optional.of(new TableSnapshot("2000-01-01 00:00:00", TableSnapshot.VersionType.TIME))));
            Assertions.assertEquals("Lance table default." + EXPIRED_TABLE
                    + " has no version at or before '2000-01-01 00:00:00'", tooEarly.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    void selectorErrorsKeepTheirMessages() {
        TestCatalog catalog = newCatalog(303, "lance_managed_errors");
        try {
            RuntimeException nonNumeric = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PLAIN_TABLE,
                            Optional.of(new TableSnapshot("abc", TableSnapshot.VersionType.VERSION))));
            Assertions.assertTrue(nonNumeric.getMessage().contains(
                    "Lance FOR VERSION AS OF requires a numeric version, but was 'abc'"), nonNumeric.getMessage());

            RuntimeException tooEarly = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PLAIN_TABLE,
                            Optional.of(new TableSnapshot("2000-01-01 00:00:00", TableSnapshot.VersionType.TIME))));
            Assertions.assertEquals("Lance table default." + PLAIN_TABLE
                    + " has no version at or before '2000-01-01 00:00:00'", tooEarly.getMessage());

            RuntimeException unparsable = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", PLAIN_TABLE,
                            Optional.of(new TableSnapshot("not-a-time", TableSnapshot.VersionType.TIME))));
            Assertions.assertTrue(unparsable.getMessage().contains(
                    "Cannot parse Lance FOR TIME AS OF value 'not-a-time'"), unparsable.getMessage());

            // The connector raises this refusal as the user's message, unwrapped.
            RuntimeException declared = Assertions.assertThrows(RuntimeException.class,
                    () -> catalog.loadTableMetadata("default", DECLARED_TABLE));
            Assertions.assertEquals("Lance table is declared in the namespace but has no data yet",
                    declared.getMessage());
        } finally {
            catalog.onClose();
        }
    }

    /** The dataset the moving table moves to, and the versions the namespace records for it there. */
    private static final class MoveTarget {
        private final String uri;
        private final String storePath;
        private final List<Long> versions;

        private MoveTarget(String uri, String storePath, List<Long> versions) {
            this.uri = uri;
            this.storePath = storePath;
            this.versions = versions;
        }
    }

    private TestCatalog newCatalog(long id, String name) {
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "lance");
        properties.put(LanceCatalogProperties.CATALOG_TYPE, "rest");
        properties.put(LanceCatalogProperties.REST_URI, restUri);
        properties.put(LanceCatalogProperties.REST_SECURITY_TYPE, "bearer");
        properties.put(LanceCatalogProperties.REST_BEARER_TOKEN, BEARER_TOKEN);
        return new TestCatalog(new LanceCatalogClient(LanceCatalogProperties.of(properties), Collections::emptyList,
                () -> 256L * 1024 * 1024));
    }

    /**
     * The 4.x catalog entry points this test was written against, on the connector's catalog client: the reads
     * {@code FOR VERSION AS OF}, {@code FOR TIME AS OF} (parsed in {@link #ZONE}), {@code @tag} and {@code @branch}
     * resolve to.
     */
    private static final class TestCatalog {
        private final LanceCatalogClient client;

        private TestCatalog(LanceCatalogClient client) {
            this.client = client;
        }

        LanceTableMetadata loadTableMetadata(String dbName, String tableName) {
            return loadTableMetadata(dbName, tableName, LanceRefSelector.latest());
        }

        LanceTableMetadata loadTableMetadata(String dbName, String tableName, Optional<TableSnapshot> snapshot) {
            return loadTableMetadata(dbName, tableName, selector(Optional.empty(), snapshot));
        }

        LanceTableMetadata loadTableMetadata(String dbName, String tableName, LanceRefSelector selector) {
            return client.loadTableMetadata(dbName, tableName, selector, new LanceMetadataMetrics());
        }

        /** A search and a plain scan read the latest version alike. */
        LanceTableMetadata loadTableMetadataForSearch(String dbName, String tableName) {
            return loadTableMetadata(dbName, tableName);
        }

        LanceTableMetadata loadBasicTableMetadata(String dbName, String tableName) {
            return loadTableMetadata(dbName, tableName);
        }

        void onClose() {
            client.close();
        }
    }

    /** {@code @branch(name)}, optionally with {@code FOR VERSION AS OF} / {@code FOR TIME AS OF} inside it. */
    private static LanceRefSelector branch(String branch, Optional<TableSnapshot> snapshot) {
        return selector(Optional.of(branch), snapshot);
    }

    private static LanceRefSelector selector(Optional<String> branch, Optional<TableSnapshot> snapshot) {
        if (!snapshot.isPresent()) {
            return LanceRefSelector.latest(branch);
        }
        String value = snapshot.get().value;
        if (snapshot.get().type == TableSnapshot.VersionType.VERSION) {
            return LanceRefSelector.version(branch, LanceSnapshotResolver.parseVersion(value));
        }
        long millis = LanceSnapshotResolver.parseTimestamp(value, ZONE).orElseThrow(
                () -> new DorisConnectorException("Cannot parse Lance FOR TIME AS OF value '" + value + "'"));
        return LanceRefSelector.atTime(branch, millis, value);
    }

    /** A {@code FOR VERSION AS OF} / {@code FOR TIME AS OF} clause, as the engine hands it over. */
    private static final class TableSnapshot {
        enum VersionType { VERSION, TIME }

        private final String value;
        private final VersionType type;

        private TableSnapshot(String value, VersionType type) {
            this.value = value;
            this.type = type;
        }
    }

    /** Writes a dataset with three versions: an empty create, then two one-fragment appends. */
    private static List<Version> writeThreeVersions(String uri) throws Exception {
        Schema schema = new Schema(Collections.singletonList(
                new Field("row_id", FieldType.notNullable(new ArrowType.Int(32, true)), null)));
        try (BufferAllocator allocator = new RootAllocator()) {
            WriteParams params = new WriteParams.Builder().withDataStorageVersion("2.0").build();
            try (Dataset created = Dataset.create(allocator, uri, schema, params)) {
                Assertions.assertEquals(1, created.version());
            }
            long readVersion = 1;
            for (int append = 0; append < 2; append++) {
                readVersion = appendRows(uri, allocator, readVersion, append * 3 + 1, append * 3 + 3);
                Thread.sleep(20);
            }
            try (Dataset dataset = Dataset.open(uri, allocator)) {
                return dataset.listVersions();
            }
        }
    }

    /** Appends one fragment holding row_id {@code first..last} and returns the committed version. */
    private static long appendRows(String uri, BufferAllocator allocator, long readVersion, int first, int last)
            throws Exception {
        Schema schema = new Schema(Collections.singletonList(
                new Field("row_id", FieldType.notNullable(new ArrowType.Int(32, true)), null)));
        WriteParams params = new WriteParams.Builder().withDataStorageVersion("2.0").build();
        int count = last - first + 1;
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            IntVector rowId = (IntVector) root.getVector("row_id");
            rowId.allocateNew(count);
            for (int i = 0; i < count; i++) {
                rowId.set(i, first + i);
            }
            rowId.setValueCount(count);
            root.setRowCount(count);
            List<FragmentMetadata> fragments = Fragment.create(uri, allocator, root, params);
            try (Dataset committed = new FragmentOperation.Append(fragments)
                    .commit(allocator, uri, Optional.of(readVersion), Collections.emptyMap())) {
                return committed.version();
            }
        }
    }

    // Three versions are written with V2 manifest naming, so version v is u64::MAX - v.
    private String manifestPath(String table, long version, String branch) {
        if (STAGED_TABLE.equals(table) && version == 3) {
            return stagedManifestStorePath;
        }
        if (CUSTOM_MANIFEST_TABLE.equals(table) && version == 3) {
            return customManifestStorePath;
        }
        if (PENDING_HEAD_TABLE.equals(table) && (version == 4 || (version == 3 && branch == null))) {
            return datasetStorePath + (branch == null ? "" : "/tree/" + branch) + "/_versions/"
                    + U64_MAX.subtract(BigInteger.valueOf(version)) + ".manifest" + STAGED_SUFFIX;
        }
        if (STAGED_UNTIMED_TABLE.equals(table) && version == 1 && Files.notExists(stagedUntimedV1Canonical)) {
            return stagedUntimedV1StorePath;
        }
        if (UNTIMED_EXPIRED_TABLE.equals(table) && version == 1) {
            return Paths.get(java.net.URI.create(expiredDatasetUri)).toAbsolutePath().toString()
                    .replaceFirst("^/", "") + "/_versions/" + U64_MAX.subtract(BigInteger.ONE)
                    + ".manifest-00000000-0000-4000-8000-000000000000";
        }
        String root = STAGED_TABLE.equals(table)
                ? Paths.get(java.net.URI.create(stagedDatasetUri)).toAbsolutePath().toString().replaceFirst("^/", "")
                : datasetStorePath;
        if (STAGED_UNTIMED_TABLE.equals(table)) {
            root = stagedUntimedStorePath;
        } else if (MANAGED_GAP_TABLE.equals(table)) {
            root = gapStorePath;
        } else if (BRANCH_ONLY_TABLE.equals(table)) {
            root = branchOnlyStorePath;
        } else if (UNTIMED_EXPIRED_TABLE.equals(table)) {
            root = Paths.get(java.net.URI.create(expiredDatasetUri)).toAbsolutePath().toString()
                    .replaceFirst("^/", "");
        } else if (RELOCATED_TABLE.equals(table) && relocated) {
            root = relocatedStorePath;
        } else if (MOVING_TABLE.equals(table) && moved) {
            root = moveTo.storePath;
        }
        if (branch != null) {
            root = root + "/tree/" + branch;
        }
        return root + "/_versions/" + U64_MAX.subtract(BigInteger.valueOf(version)) + ".manifest";
    }

    /** The error for a branch the namespace lacks; Lance's Directory namespace reports a missing table. */
    private String missingBranchJson(String table, String branch) {
        return DIRECTORY_ERRORS_TABLE.equals(table)
                ? "{\"error\":\"branch '" + branch + "' not found for table at '" + locationOf(table)
                        + "'\",\"code\":4}"
                : "{\"error\":\"table branch " + branch + " not found\",\"code\":22}";
    }

    /** The versions the stub namespace records on a branch. */
    private List<Long> namespaceBranchVersions(String table, String branch) {
        if ((EMPTY_TABLE.equals(table) || CUSTOM_MANIFEST_TABLE.equals(table)) && BRANCH.equals(branch)) {
            return Arrays.asList(2L, 3L);
        }
        if (BRANCH_ONLY_TABLE.equals(table) && BRANCH.equals(branch)) {
            return Arrays.asList(3L, 4L);
        }
        if (UNRECORDED_BRANCH_TABLE.equals(table) && BRANCH.equals(branch)) {
            return Collections.emptyList();
        }
        if (MISSING_HEAD_TABLE.equals(table) && BRANCH.equals(branch)) {
            return Arrays.asList(2L, 3L, 9L);
        }
        if (PENDING_HEAD_TABLE.equals(table) && BRANCH.equals(branch)) {
            return Arrays.asList(2L, 3L, 4L);
        }
        if (FULL_TABLE.equals(table) && BRANCH.equals(branch)) {
            List<Long> versions = new java.util.ArrayList<>();
            for (long v = 2; v <= branchVersions; v++) {
                versions.add(v);
            }
            return versions;
        }
        return null;
    }

    /** The location DescribeTable reports; the expired table has its own dataset. */
    private String locationOf(String table) {
        if (PLAIN_GAP_TABLE.equals(table) || MANAGED_GAP_TABLE.equals(table)) {
            return gapDatasetUri;
        }
        if (BRANCH_ONLY_TABLE.equals(table)) {
            return branchOnlyDatasetUri;
        }
        if (EXPIRED_TABLE.equals(table) || UNTIMED_EXPIRED_TABLE.equals(table)) {
            return expiredDatasetUri;
        }
        if (STAGED_TABLE.equals(table)) {
            return stagedDatasetUri;
        }
        if (STAGED_UNTIMED_TABLE.equals(table)) {
            return stagedUntimedDatasetUri;
        }
        if (RELOCATED_TABLE.equals(table) && relocated) {
            return relocatedDatasetUri;
        }
        if (MOVING_TABLE.equals(table) && moved) {
            return moveTo.uri;
        }
        if (NO_LOCATION_TABLE.equals(table)) {
            return "";
        }
        return datasetUri;
    }

    private void handleRequest(HttpExchange exchange) throws IOException {
        byte[] body = exchange.getRequestBody().readAllBytes();
        String path = exchange.getRequestURI().getPath();
        String query = String.valueOf(exchange.getRequestURI().getQuery());
        requestPaths.add(path);
        requestQueries.add(query);

        int status = 200;
        String response;
        if (!("Bearer " + BEARER_TOKEN).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
            status = 401;
            response = "{\"error\":\"unauthorized\",\"code\":16}";
        } else if (path.matches("/v1/table/[^/]+/version/list")) {
            String table = path.split("/")[3];
            java.util.regex.Matcher branchMatcher = java.util.regex.Pattern.compile("(?:^|&)branch=([^&]+)")
                    .matcher(query);
            String branch = branchMatcher.find()
                    ? java.net.URLDecoder.decode(branchMatcher.group(1), "UTF-8") : null;
            List<Long> versions = branch == null ? namespaceVersions.get(table)
                    : namespaceBranchVersions(table, branch);
            if (branch != null && versions == null) {
                status = 404;
                response = missingBranchJson(table, branch);
            } else if (versions == null) {
                status = 400;
                response = "{\"error\":\"versions are not managed\",\"code\":13}";
            } else if (PAGED_TABLE.equals(table) && !query.contains("limit=")) {
                // One version per page, oldest first, with the index of the next one as the token.
                java.util.regex.Matcher tokenMatcher = java.util.regex.Pattern.compile("(?:^|&)page_token=(\\d+)")
                        .matcher(query);
                int start = tokenMatcher.find() ? Integer.parseInt(tokenMatcher.group(1)) : 0;
                response = "{\"versions\":[" + tableVersionJson(table, versions.get(start), branch) + "]"
                        + (start + 1 < versions.size() ? ",\"page_token\":\"" + (start + 1) + "\"" : "") + "}";
            } else {
                boolean descending = query.contains("descending=true");
                java.util.regex.Matcher limitMatcher = java.util.regex.Pattern.compile("(?:^|&)limit=(\\d+)")
                        .matcher(query);
                int limit = limitMatcher.find() ? Integer.parseInt(limitMatcher.group(1)) : versions.size();
                StringBuilder entries = new StringBuilder();
                for (int i = 0; i < Math.min(limit, versions.size()); i++) {
                    long version = versions.get(descending ? versions.size() - 1 - i : i);
                    if (entries.length() > 0) {
                        entries.append(',');
                    }
                    entries.append(tableVersionJson(table, version, branch));
                }
                response = "{\"versions\":[" + entries + "]}";
            }
        } else if (path.matches("/v1/table/[^/]+/version/describe")) {
            String table = path.split("/")[3];
            JsonNode request = JSON.readTree(new String(body, StandardCharsets.UTF_8));
            JsonNode requested = request.get("version");
            String branch = request.hasNonNull("branch") ? request.get("branch").asText() : null;
            List<Long> versions = branch == null ? namespaceVersions.get(table)
                    : namespaceBranchVersions(table, branch);
            long version = requested == null ? -1 : requested.asLong();
            if (branch != null && versions == null) {
                status = 404;
                response = missingBranchJson(table, branch);
            } else if (FLAKY_TABLE.equals(table) && version == 2) {
                status = 500;
                response = "{\"error\":\"version store unavailable\",\"code\":18}";
            } else if (versions == null || !versions.contains(version)) {
                status = 404;
                response = "{\"error\":\"table version " + version + " not found\",\"code\":11}";
            } else {
                response = "{\"version\":" + tableVersionJson(table, version, branch) + "}";
            }
        } else if (path.matches("/v1/table/[^/]+/describe")) {
            String table = path.split("/")[3];
            boolean managed = namespaceVersions.containsKey(table);
            boolean declared = DECLARED_TABLE.equals(table);
            boolean plain = PLAIN_TABLE.equals(table) || EXPIRED_TABLE.equals(table) || PLAIN_GAP_TABLE.equals(table);
            if (!managed && !plain && !declared) {
                status = 404;
                response = "{\"error\":\"table not found\",\"code\":4}";
            } else {
                String location = locationOf(table);
                String tableUri = MISMATCH_TABLE.equals(table) || NO_LOCATION_TABLE.equals(table)
                        ? expiredDatasetUri : location;
                if (MOVING_TABLE.equals(table) && moveOnDescribe && !moved) {
                    namespaceVersions.put(MOVING_TABLE, moveTo.versions);
                    moved = true;
                }
                response = "{\"table\":\"" + table + "\",\"namespace\":[],"
                        + "\"location\":\"" + location + "\",\"table_uri\":\"" + tableUri + "\","
                        + "\"storage_options\":{" + (ROTATING_TABLE.equals(table)
                                ? "\"" + GENERATION_OPTION + "\":\"" + rotatingDescribes.incrementAndGet() + "\"" : "")
                        + "},"
                        + "\"managed_versioning\":" + managed + ","
                        + "\"is_only_declared\":" + declared + "}";
            }
        } else if (path.endsWith("/table/list")) {
            response = "{\"tables\":[]}";
        } else if (path.endsWith("/list")) {
            response = "{\"namespaces\":[]}";
        } else {
            status = 404;
            response = "{\"error\":\"not found\",\"code\":4}";
        }
        byte[] responseBytes = response.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, responseBytes.length);
        exchange.getResponseBody().write(responseBytes);
        exchange.close();
    }

    private String tableVersionJson(String table, long version, String branch) {
        String manifestPath = manifestPath(table, version, branch);
        long size;
        try {
            size = Files.size(Paths.get("/" + manifestPath));
        } catch (IOException e) {
            size = 0;
        }
        // Branch versions are reported without commit times; the manifests in storage give them.
        String commitTime = UNTIMED_TABLE.equals(table) || STAGED_UNTIMED_TABLE.equals(table)
                || UNTIMED_EXPIRED_TABLE.equals(table) || MOVING_TABLE.equals(table)
                || PENDING_HEAD_TABLE.equals(table) || branch != null
                ? "" : ",\"timestamp_millis\":"
                + datasetVersions.get(MISTIMED_TABLE.equals(table) ? 0 : (int) version - 1).getDataTime().toInstant()
                        .toEpochMilli();
        return "{\"version\":" + version + ",\"manifest_path\":\"" + manifestPath
                + "\",\"manifest_size\":" + size + commitTime + "}";
    }
}
