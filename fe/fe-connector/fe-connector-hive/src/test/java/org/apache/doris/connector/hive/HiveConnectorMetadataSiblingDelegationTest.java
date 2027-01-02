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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorColumnStatistics;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorTableStatistics;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.SiblingConnector;
import org.apache.doris.connector.spi.ddl.BranchChange;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.ddl.DropRefChange;
import org.apache.doris.connector.spi.ddl.PartitionFieldChange;
import org.apache.doris.connector.spi.ddl.TagChange;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.NoOpConnectorTransaction;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorTableFreshness;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorFilterConstraint;
import org.apache.doris.connector.spi.pushdown.FilterApplicationResult;
import org.apache.doris.connector.spi.scan.ConnectorTopNScan;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the HMS-cutover §4.4 S3 gateway metadata delegation: {@link HiveConnectorMetadata}'s per-handle methods
 * route by the concrete handle type — a hive handle runs the existing hive logic, a foreign (iceberg) handle is
 * forwarded to the embedded iceberg sibling connector — and NEVER cast the foreign handle.
 *
 * <p>Live since the hms flip: {@code getTableHandle} builds a foreign (iceberg/hudi) handle for
 * iceberg-on-HMS / hudi-on-HMS tables, so these assertions are a Rule-9 guard that the divert contract (forward
 * every per-handle read + DROP/TRUNCATE, return the sibling's handle UNMODIFIED, fill the iceberg-only silent
 * gaps) stays correct. The hive-handle byte-parity for these methods is covered by the existing per-method
 * suites.</p>
 */
public class HiveConnectorMetadataSiblingDelegationTest {

    /** A foreign (non-hive) handle — the marker type the iceberg sibling's getTableHandle produces post-flip. */
    private static final class ForeignHandle implements ConnectorTableHandle {
    }

    private final ForeignHandle foreignHandle = new ForeignHandle();
    private final RecordingSiblingMetadata siblingMetadata = new RecordingSiblingMetadata();
    private final RecordingSiblingConnector siblingConnector = new RecordingSiblingConnector(siblingMetadata);

    // A session whose per-statement scope is NONE (offline): the sibling-metadata funnel runs its factory on every
    // forward, so the sibling is consulted per call exactly as before the funnel — these forwarding assertions are
    // byte-equivalent to the pre-funnel behavior. Per-statement REUSE (one sibling metadata across many forwards)
    // is pinned by the "per-statement sibling-metadata funnel" tests below, which run under a live TestStatementScope.
    private final ConnectorSession session = new ScopeSession(1L, "q1", ConnectorStatementScope.NONE);

    /**
     * The by-TYPE force-build supplier constructor arg. This suite exercises only per-handle (by-handle) sites —
     * which must ALL route via the peek resolver — and never calls getTableHandle (the only by-type site), so the
     * supplier must never be invoked here. It fails loud if it is, so a per-handle site that regressed from
     * {@code ownerOf(handle)} (peek resolver) to {@code siblingFor(HiveTableType.ICEBERG)} (by-type
     * force-build supplier) blows up instead of silently returning the same sibling.
     */
    private static final Function<HiveTableType, SiblingConnector> SUPPLIER_MUST_NOT_BE_USED = type -> {
        throw new AssertionError(
                "a per-handle site must route via the peek resolver, not the by-type force-build supplier");
    };

    /**
     * Metadata wired so every foreign-handle per-handle site MUST route via the by-handle peek resolver (which
     * returns the recording sibling), while the by-type force-build supplier is a fail-loud stub (see
     * {@link #SUPPLIER_MUST_NOT_BE_USED}). hmsClient is null: the hive path is never exercised here. This suite
     * pins that the per-handle sites FORWARD the whole surface; the 3-way ownsHandle dispatch that PICKS the owner
     * is pinned by {@code HiveConnectorThreeWayRoutingTest}.
     */
    private HiveConnectorMetadata withSibling() {
        return new HiveConnectorMetadata(null, HiveTestProperties.minimal(), new FakeConnectorContext(),
                SUPPLIER_MUST_NOT_BE_USED,
                handle -> new SiblingConnector("iceberg", siblingConnector));
    }

    private HiveTableHandle hiveHandle() {
        return new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE).build();
    }

    /**
     * The completeness lock, in the direction the two {@code EXPECTED_*} lists cannot see.
     *
     * <p>Those lists fail when a delegation is DROPPED - the recorded call sequence changes. They say
     * nothing when one is ADDED: a new sibling-forwarding method that no case here drives simply is not in
     * the list and nothing notices, which is how {@code listsPartitionsAtSnapshot} - the path a hudi-on-HMS
     * table actually takes for every time-travel query - reached this branch untested.
     *
     * <p>So the source is the input, not the test: every method of {@code HiveConnectorMetadata} that
     * mentions a sibling resolver has to be classified, either as driven here or as driven somewhere named.
     * Adding a delegation without doing one of the two fails this case with the method's name in the
     * message.
     *
     * <p>Reads the file rather than reflecting on the class because what has to be classified is a method
     * that FORWARDS, and forwarding is a property of the body, not of the signature.
     */
    @Test
    public void everySiblingDelegationInTheSourceIsClassified() throws IOException {
        Path source = metadataSource();
        Assumptions.assumeTrue(source != null,
                "HiveConnectorMetadata.java was not found from the working directory, so this cannot run");

        Set<String> delegating = new TreeSet<>();
        String current = null;
        for (String line : Files.readAllLines(source, StandardCharsets.UTF_8)) {
            Matcher declaration = METHOD_DECLARATION.matcher(line);
            if (declaration.find() && !line.substring(0, line.indexOf('(')).contains("=")) {
                current = declaration.group(1);
            }
            if (current != null && SIBLING_RESOLVER.matcher(line).find()) {
                delegating.add(current);
            }
        }
        Assertions.assertTrue(delegating.size() > 30,
                "only " + delegating.size() + " delegating methods found in " + source + "; the scanner above "
                        + "has gone stale and this lock is no longer locking anything");

        Set<String> classified = new TreeSet<>(RecordingSiblingMetadata.EXPECTED_METHODS);
        classified.addAll(RecordingSiblingMetadata.EXPECTED_WRITE_METHODS);
        classified.addAll(DELEGATIONS_DRIVEN_ELSEWHERE.keySet());
        // The recorder labels the two getTableSchema overloads apart; the source knows one name.
        classified.add("getTableSchema");

        Set<String> unclassified = new TreeSet<>(delegating);
        unclassified.removeAll(classified);
        Assertions.assertEquals(Collections.emptySet(), unclassified,
                "HiveConnectorMetadata forwards these to a sibling and nothing says where that is covered: "
                        + unclassified + ". Drive each one from everyPerHandleMethodForwardsAForeignHandleToTheSibling"
                        + " (or its write sibling) and add it to the matching EXPECTED_* list, or add it to "
                        + "DELEGATIONS_DRIVEN_ELSEWHERE naming the test that does. An unclassified delegation is "
                        + "an untested one - it is how a foreign handle ends up answered by the gateway itself.");
    }

    /**
     * {@code HiveConnectorMetadata.java}, found by walking up from wherever the tests are run - the module
     * directory under surefire, the repository root under an IDE. Null when neither works.
     */
    private static Path metadataSource() {
        Path relative = Paths.get("src", "main", "java", "org", "apache", "doris", "connector", "hive",
                "HiveConnectorMetadata.java");
        for (Path dir = Paths.get("").toAbsolutePath(); dir != null; dir = dir.getParent()) {
            Path candidate = dir.resolve(relative);
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
            candidate = dir.resolve("fe").resolve("fe-connector").resolve("fe-connector-hive").resolve(relative);
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
        }
        return null;
    }

    /** A method declaration at class-member indentation, whose name is what the body below belongs to. */
    private static final Pattern METHOD_DECLARATION =
            Pattern.compile("^    (?!@)(?!//)(?!\\*)[A-Za-z_].*?\\b(\\w+)\\s*\\(");
    /** Any of the sibling resolvers of HiveConnectorMetadata. */
    private static final Pattern SIBLING_RESOLVER = Pattern.compile(
            "\\b(?:ownerOf|siblingFor)\\s*\\(");

    /**
     * Sibling delegations this suite deliberately does not drive, and where each is covered instead.
     * An entry here is a claim someone can check, which is the whole point of not simply skipping them.
     */
    private static final Map<String, String> DELEGATIONS_DRIVEN_ELSEWHERE;

    static {
        Map<String, String> elsewhere = new LinkedHashMap<>();
        elsewhere.put("ownerOf", "the by-handle resolver, driven by every case here");
        elsewhere.put("siblingFor", "by-type routing, covered by HiveConnectorThreeWayRoutingTest");
        elsewhere.put("createTable", "HivePaimonSiblingTest checks the explicitly requested engine");
        elsewhere.put("withSearch", "HivePaimonSiblingTest checks search prepare and filter forwarding");
        elsewhere.put("supportsCastPredicatePushdown", "HivePaimonSiblingTest checks both scan flags");
        elsewhere.put("supportsColumnHandleSnapshotPin", "HivePaimonSiblingTest checks both scan flags");
        elsewhere.put("usesStatementSnapshotForOptions", "HivePaimonSiblingTest checks option selectors");
        elsewhere.put("delegatedTableSchema",
                "the body both getTableSchema overloads share, driven through each of them by the"
                        + " capability-reflection cases here");
        elsewhere.put("getTableHandle",
                "the pivot that PRODUCES a foreign handle rather than consuming one, so it cannot be driven"
                        + " with the foreignHandle these cases use; covered by HiveConnectorThreeWayRoutingTest");
        elsewhere.put("beginTransaction",
                "the two write plans downcast to different concrete transaction types, so the selection is"
                        + " symmetric and needs both directions; covered by HiveConnectorTransactionTest");
        elsewhere.put("withIcebergViewMetadata",
                "routes an Iceberg view's getViewDefinition, getViewMetadata and dropView to the iceberg sibling by"
                        + " relation kind, because a view has no scan handle to carry; covered by"
                        + " HiveConnectorMetadataViewTest#icebergViewsUseTheSiblingWithOrWithoutMirrorText");
        DELEGATIONS_DRIVEN_ELSEWHERE = Collections.unmodifiableMap(elsewhere);
    }

    @Test
    public void everyPerHandleMethodForwardsAForeignHandleToTheSibling() {
        HiveConnectorMetadata md = withSibling();

        // ---- set (a): methods hive overrides — a foreign handle must NOT run hive logic, it must divert ----
        md.getTableSchema(session, foreignHandle);
        md.getColumnHandles(session, foreignHandle);
        md.getTableStatistics(session, foreignHandle);
        md.getColumnStatistics(session, foreignHandle, "c");
        long size = md.estimateDataSizeByListingFiles(session, foreignHandle);
        Optional<FilterApplicationResult<ConnectorTableHandle>> filter = md.applyFilter(session, foreignHandle, null);
        List<String> partNames = md.listPartitionNames(session, foreignHandle);
        md.listPartitions(session, foreignHandle, Optional.empty());
        ConnectorMvccSnapshot pin = md.beginQuerySnapshot(session, foreignHandle).orElse(null);
        md.getTableFreshness(session, foreignHandle);
        md.getPartitionFreshnessMillis(session, foreignHandle, "p");
        Map<String, Long> partitionFreshness = md.getPartitionsFreshnessMillis(
                session, foreignHandle, Collections.singletonList("p"));
        md.dropTable(session, foreignHandle);
        md.truncateTable(session, foreignHandle, Collections.emptyList());
        List<Long> fileSizes = md.listFileSizes(session, foreignHandle);

        // ---- set (b): methods hive does NOT override — the silent gaps that must be filled by forwarding ----
        md.getTableSchema(session, foreignHandle, null);
        md.getMvccPartitionView(session, foreignHandle);
        md.resolveTimeTravel(session, foreignHandle, null);
        ConnectorTableHandle afterSnapshot = md.applySnapshot(session, foreignHandle, null);
        List<ConnectorExpression> predicates = md.getSyntheticScanPredicates(session, foreignHandle, null);
        ConnectorTableHandle afterScope = md.applyRewriteFileScope(session, foreignHandle, Collections.emptySet());
        Assertions.assertFalse(md.canFetchTopNColumnsByRowId(session,
                new ConnectorTopNScan(foreignHandle, List.of("sort", "payload"))));
        ConnectorTableHandle afterTopn = md.applyTopnLazyMaterialization(session, foreignHandle, List.of("payload"));
        List<String> sysTables = md.listSupportedSysTables(session, foreignHandle);
        Optional<ConnectorTableHandle> sysHandle = md.getSysTableHandle(session, foreignHandle, "snapshots");
        // "snapshots" (not "partitions"): hive's own logic returns false for it, so a true answer proves the
        // reply came from the sibling, not hive.
        boolean sysIsTvf = md.isPartitionValuesSysTable(session, foreignHandle, "snapshots");
        // true from the sibling against hive's own hard-coded false, so this asserts the answer and not
        // merely the call: hive has no time travel, and answering for a hudi-on-HMS table would report the
        // gateway's snapshot-blindness and leave every FOR TIME AS OF query with partition=0/0.
        boolean pinsPartitions = md.listsPartitionsAtSnapshot(session, foreignHandle);
        ConnectorMvccSnapshot restored = md.restorePartitionValuesSnapshot(
                session, foreignHandle, 42L, 7L, "partition-fingerprint");

        // Every per-handle method reached the sibling (proves the divert covers the whole surface).
        Assertions.assertEquals(RecordingSiblingMetadata.EXPECTED_METHODS, siblingMetadata.calls,
                "every per-handle read + DROP/TRUNCATE + iceberg-only gap method must forward a foreign handle");

        // A few return values prove the ANSWER is the sibling's, not hive's default.
        Assertions.assertEquals(RecordingSiblingMetadata.SENTINEL_SIZE, size,
                "estimateDataSize must return the sibling's value, not hive's -1");
        Assertions.assertEquals(RecordingSiblingMetadata.SENTINEL_SNAPSHOT_ID, pin.getSnapshotId(),
                "beginQuerySnapshot must return the sibling's snapshot-id pin, not hive's -1 last-modified pin");
        Assertions.assertEquals(Collections.singletonMap("p", 55L), partitionFreshness,
                "getPartitionsFreshnessMillis must return the sibling's result");
        Assertions.assertEquals(Collections.singletonList("sibling-part"), partNames,
                "listPartitionNames must return the sibling's names");
        Assertions.assertEquals(Collections.singletonList("snapshots"), sysTables,
                "iceberg-on-HMS system tables must resolve through the sibling (hive exposes only partitions)");
        Assertions.assertTrue(sysIsTvf,
                "isPartitionValuesSysTable must return the sibling's answer for a foreign handle, not hive's — "
                        + "dropping this delegation would misroute an iceberg-on-HMS t$partitions into the hive TVF");
        Assertions.assertTrue(pinsPartitions,
                "listsPartitionsAtSnapshot must return the sibling's answer, not hive's constant false — this is "
                        + "the path a hudi-on-HMS table actually takes, and it decides whether fe-core pins the "
                        + "real partition set for a time-travel query or an empty one");
        Assertions.assertEquals(RecordingSiblingMetadata.SENTINEL_FILE_SIZES, fileSizes,
                "listFileSizes must return the sibling's file sizes, not hive's empty list");
        Assertions.assertSame(session, siblingMetadata.lastRestoreSession);
        Assertions.assertSame(foreignHandle, siblingMetadata.lastRestoreHandle);
        Assertions.assertSame(siblingMetadata.restoredSnapshot, restored);
        Assertions.assertEquals(42L, restored.getSnapshotId());
        Assertions.assertEquals(7L, restored.getSchemaId());
        Assertions.assertEquals(Optional.of("partition-fingerprint"), restored.getPartitionValuesFingerprint());

        // Handle-out methods must return the sibling's handle/result UNMODIFIED (a rewrap poisons a scan cast).
        Assertions.assertSame(siblingMetadata.filterResult, filter, "applyFilter must return the sibling result");
        Assertions.assertSame(RecordingSiblingMetadata.SIBLING_HANDLE, afterSnapshot,
                "applySnapshot must thread and return the sibling's handle unmodified");
        Assertions.assertSame(RecordingSiblingMetadata.SIBLING_HANDLE, afterScope,
                "applyRewriteFileScope must return the sibling's handle unmodified");
        Assertions.assertSame(RecordingSiblingMetadata.SIBLING_HANDLE, afterTopn,
                "applyTopnLazyMaterialization must return the sibling's handle unmodified");
        Assertions.assertSame(RecordingSiblingMetadata.SIBLING_HANDLE, sysHandle.orElse(null),
                "getSysTableHandle must return the sibling's sys-table handle unmodified");
        Assertions.assertSame(RecordingSiblingMetadata.SIBLING_PREDICATES, predicates,
                "getSyntheticScanPredicates must return the sibling's residual predicates unmodified — a "
                        + "hudi-on-HMS @incr read gets its row filter from the hudi sibling, not hive's empty default");
    }

    @Test
    public void hiveHandleRunsHiveBranchAndNeverConsultsSibling() {
        HiveConnectorMetadata md = withSibling();
        HiveTableHandle hive = hiveHandle();

        // The set-(b) + beginQuerySnapshot branches reproduce the SPI default / hive pin WITHOUT the sibling and
        // without touching the (null) hmsClient — proving the guard falls through to the hive path for a hive handle.
        Assertions.assertFalse(md.getMvccPartitionView(session, hive).isPresent(), "hive has no range partition view");
        Assertions.assertFalse(md.resolveTimeTravel(session, hive, null).isPresent(), "hive has no time travel");
        Assertions.assertSame(hive, md.applySnapshot(session, hive, null), "hive applySnapshot returns the handle");
        Assertions.assertTrue(md.getSyntheticScanPredicates(session, hive, null).isEmpty(),
                "plain hive has no synthetic scan predicate");
        Assertions.assertSame(hive, md.applyRewriteFileScope(session, hive, Collections.emptySet()),
                "hive applyRewriteFileScope returns the handle");
        Assertions.assertSame(hive, md.applyTopnLazyMaterialization(session, hive, List.of("payload")),
                "hive applyTopnLazyMaterialization returns the handle");
        Assertions.assertEquals(Collections.singletonList("partitions"), md.listSupportedSysTables(session, hive),
                "hive exposes the partitions sys table (t$partitions), served by the partition_values TVF");
        Assertions.assertTrue(md.isPartitionValuesSysTable(session, hive, "partitions"),
                "hive's partitions sys table is TVF-backed");
        Assertions.assertFalse(md.isPartitionValuesSysTable(session, hive, "snapshots"),
                "hive exposes no sys table other than partitions");
        Assertions.assertFalse(md.getSysTableHandle(session, hive, "snapshots").isPresent(),
                "hive's TVF-backed sys table has no native handle");
        ConnectorMvccSnapshot pin = md.beginQuerySnapshot(session, hive).orElse(null);
        Assertions.assertNotNull(pin);
        Assertions.assertEquals(-1L, pin.getSnapshotId(), "hive's pin is the empty (-1) last-modified pin");
        Assertions.assertTrue(pin.isLastModifiedFreshness(), "hive's pin flags last-modified freshness");
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> md.restorePartitionValuesSnapshot(session, hive, 42L, 7L, "partition-fingerprint"));

        Assertions.assertEquals(0, siblingConnector.getMetadataCount,
                "a hive handle must never build/consult the iceberg sibling");
        Assertions.assertTrue(siblingMetadata.calls.isEmpty(), "the sibling must not be forwarded a hive handle");
    }

    @Test
    public void pinnedColumnHandlesReachTheSiblingSnapshotOverload() {
        HiveConnectorMetadata md = withSibling();
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder().snapshotId(7).schemaId(2).build();
        md.getColumnHandles(session, foreignHandle, snapshot);
        Assertions.assertEquals(Collections.singletonList("getColumnHandlesAtSnapshot"), siblingMetadata.calls);
        Assertions.assertSame(snapshot, siblingMetadata.lastSchemaSnapshot);
    }

    @Test
    public void foreignHandleFailsLoudWhenNoSiblingConfigured() {
        // The 3-arg constructor (hive-only construction) installs a fail-loud supplier: a foreign handle must
        // raise a clear error, not NPE deep in a forward.
        HiveConnectorMetadata md = new HiveConnectorMetadata(null, HiveTestProperties.minimal(),
                new FakeConnectorContext());
        Assertions.assertThrows(DorisConnectorException.class, () -> md.getTableSchema(session, foreignHandle),
                "a foreign handle with no sibling configured must fail loud");
    }

    @Test
    public void everyForeignWriteOperationForwardsAForeignHandleToTheSibling() {
        HiveConnectorMetadata md = withSibling();

        // The 14 ALTER-DDL mutators + 2 write validators + metadata delete: a foreign (iceberg-on-HMS) handle
        // must divert, never run the hive branch and never be cast. Change objects are null — the guard fires on
        // the handle type before any param is touched.
        md.renameTable(session, foreignHandle, "new");
        md.setTableProperties(session, foreignHandle, Collections.emptyMap());
        md.addColumn(session, foreignHandle, null, null);
        md.addColumns(session, foreignHandle, Collections.emptyList());
        md.dropColumn(session, foreignHandle, "c");
        md.renameColumn(session, foreignHandle, "a", "b");
        md.modifyColumn(session, foreignHandle, null, null);
        md.reorderColumns(session, foreignHandle, Collections.emptyList());
        md.addNestedColumn(session, foreignHandle, null, null, null);
        md.dropNestedColumn(session, foreignHandle, null);
        md.renameNestedColumn(session, foreignHandle, null, "b");
        md.modifyNestedColumn(session, foreignHandle, null, null, null);
        md.modifyColumnComment(session, foreignHandle, null, "c");
        md.createOrReplaceBranch(session, foreignHandle, null);
        md.createOrReplaceTag(session, foreignHandle, null);
        md.dropBranch(session, foreignHandle, null);
        md.dropTag(session, foreignHandle, null);
        md.addPartitionField(session, foreignHandle, null);
        md.dropPartitionField(session, foreignHandle, null);
        md.replacePartitionField(session, foreignHandle, null);
        md.validateRowLevelDmlMode(session, foreignHandle, null);
        md.validateStaticPartitionColumns(session, foreignHandle, Collections.emptyList());
        // Empty list on purpose: a foreign handle must forward REGARDLESS of emptiness (the empty-early-return is
        // hive-only) — this would fail if the empty check were placed before the foreign-handle divert.
        md.validateWritePartitionNames(session, foreignHandle, Collections.emptyList());
        ConnectorExpression predicate = new ConnectorColumnRef("id", ConnectorType.of("INT"));
        BooleanSupplier cancellation = () -> true;
        OptionalLong deleted = md.deleteUsingMetadata(
                session, foreignHandle, Optional.of(predicate), "bound-generation", cancellation);

        Assertions.assertEquals(RecordingSiblingMetadata.EXPECTED_WRITE_METHODS, siblingMetadata.calls,
                "every ALTER-DDL mutator + write validator must forward a foreign handle to the sibling");
        Assertions.assertEquals(OptionalLong.of(RecordingSiblingMetadata.SENTINEL_DELETED_ROWS), deleted,
                "metadata delete must return the sibling's result");
        Assertions.assertSame(predicate, siblingMetadata.lastDeletePredicate,
                "metadata delete must forward the exact predicate");
        Assertions.assertEquals("bound-generation", siblingMetadata.lastBoundWriteMetadataIdentity,
                "metadata delete must forward the write-generation fence");
        Assertions.assertSame(cancellation, siblingMetadata.lastCancellation,
                "metadata delete must forward the cancellation callback");
    }

    @Test
    public void hiveHandleRejectsNonEmptyPartitionNamesWithLegacyMessage() {
        HiveConnectorMetadata md = withSibling();
        HiveTableHandle hive = hiveHandle();

        // Net-new port of the legacy fe-core reject (retired BindSink.bindHiveTableSink): the dynamic
        // partition-NAME list form INSERT ... PARTITION(p1, p2) is unsupported on a hive table. UNLIKE the two
        // permissive validators, a hive handle here THROWS the EXACT legacy message on a non-empty list. The e2e
        // test_hive_write_type.groovy asserts on this literal substring, so it must stay byte-identical.
        assertThrowsMessage(() -> md.validateWritePartitionNames(session, hive, Arrays.asList("p1", "p2")),
                "Not support insert with partition spec in hive catalog.");

        // An empty list (a plain INSERT ... SELECT or a static PARTITION(col='val') INSERT) is legal plain-hive
        // and MUST return silently — a throw here would newly reject legal writes.
        md.validateWritePartitionNames(session, hive, Collections.emptyList());

        Assertions.assertEquals(0, siblingConnector.getMetadataCount,
                "a hive handle must never build/consult the iceberg sibling to validate partition names");
        Assertions.assertTrue(siblingMetadata.calls.isEmpty(), "the sibling must not be forwarded a hive handle");
    }

    @Test
    public void hiveHandleAlterDdlThrowsAndValidateIsNoopAndNeverConsultsSibling() {
        HiveConnectorMetadata md = withSibling();
        HiveTableHandle hive = hiveHandle();

        // Group-1: ALTER-DDL for a hive handle throws the EXACT inherited SPI-default message (byte-parity with
        // pre-override behavior) without building or consulting the sibling.
        assertThrowsMessage(() -> md.renameTable(session, hive, "n"), "RENAME TABLE not supported");
        assertThrowsMessage(() -> md.setTableProperties(session, hive, Collections.emptyMap()),
                "SET TABLE PROPERTIES not supported");
        assertThrowsMessage(() -> md.addColumn(session, hive, null, null), "ADD COLUMN not supported");
        assertThrowsMessage(() -> md.addColumns(session, hive, Collections.emptyList()), "ADD COLUMNS not supported");
        assertThrowsMessage(() -> md.dropColumn(session, hive, "c"), "DROP COLUMN not supported");
        assertThrowsMessage(() -> md.renameColumn(session, hive, "a", "b"), "RENAME COLUMN not supported");
        assertThrowsMessage(() -> md.modifyColumn(session, hive, null, null), "MODIFY COLUMN not supported");
        assertThrowsMessage(() -> md.reorderColumns(session, hive, Collections.emptyList()),
                "REORDER COLUMNS not supported");
        assertThrowsMessage(() -> md.addNestedColumn(session, hive, null, null, null),
                "nested ADD COLUMN not supported");
        assertThrowsMessage(() -> md.dropNestedColumn(session, hive, null), "nested DROP COLUMN not supported");
        assertThrowsMessage(() -> md.renameNestedColumn(session, hive, null, "b"),
                "nested RENAME COLUMN not supported");
        assertThrowsMessage(() -> md.modifyNestedColumn(session, hive, null, null, null),
                "nested MODIFY COLUMN not supported");
        assertThrowsMessage(() -> md.modifyColumnComment(session, hive, null, "c"),
                "MODIFY COLUMN COMMENT not supported");
        assertThrowsMessage(() -> md.createOrReplaceBranch(session, hive, null), "CREATE/REPLACE BRANCH not supported");
        assertThrowsMessage(() -> md.createOrReplaceTag(session, hive, null), "CREATE/REPLACE TAG not supported");
        assertThrowsMessage(() -> md.dropBranch(session, hive, null), "DROP BRANCH not supported");
        assertThrowsMessage(() -> md.dropTag(session, hive, null), "DROP TAG not supported");
        assertThrowsMessage(() -> md.addPartitionField(session, hive, null), "ADD PARTITION FIELD not supported");
        assertThrowsMessage(() -> md.dropPartitionField(session, hive, null), "DROP PARTITION FIELD not supported");
        assertThrowsMessage(() -> md.replacePartitionField(session, hive, null), "REPLACE PARTITION FIELD not supported");

        // Group-2: validate* for a hive handle MUST return silently — a throw here would newly reject legal
        // plain-hive row-level DML / static-partition INSERTs.
        md.validateRowLevelDmlMode(session, hive, null);
        md.validateStaticPartitionColumns(session, hive, Collections.emptyList());
        Assertions.assertEquals(OptionalLong.empty(),
                md.deleteUsingMetadata(session, hive, Optional.empty(), null, () -> false),
                "a real Hive handle must keep the metadata-delete fallback");

        Assertions.assertEquals(0, siblingConnector.getMetadataCount,
                "a hive handle must never build/consult the iceberg sibling for ALTER-DDL / validate");
        Assertions.assertTrue(siblingMetadata.calls.isEmpty(), "the sibling must not be forwarded a hive handle");
    }

    @Test
    public void beginTransactionForwardsAForeignHandleToTheSibling() {
        HiveConnectorMetadata md = withSibling();

        // A foreign (iceberg-on-HMS) write must open the SIBLING's transaction, so iceberg's write plan can
        // downcast the session-bound transaction to IcebergConnectorTransaction — a HiveConnectorTransaction
        // (what the unconditional open would bind) would ClassCastException there.
        ConnectorTransaction txn = md.beginTransaction(session, foreignHandle);

        Assertions.assertSame(RecordingSiblingMetadata.SIBLING_TXN, txn,
                "a foreign handle must open the sibling's transaction, not a hive one");
        Assertions.assertEquals(Collections.singletonList("beginTransaction"), siblingMetadata.calls,
                "beginTransaction must forward the foreign handle to the sibling");
        Assertions.assertEquals(1, siblingConnector.getMetadataCount, "the sibling must be consulted once");
    }

    @Test
    public void beginTransactionForHiveHandleOpensHiveTxnAndNeverConsultsSibling() {
        // A hive handle must fall through to the connector-level beginTransaction. Stub the no-arg factory so the
        // test does not build a real HiveConnectorTransaction (which spins a file-system thread pool); the point
        // is the per-handle guard routes a hive handle to the connector's OWN transaction, a foreign one to the
        // sibling. The selection must be symmetric — hive and iceberg write plans downcast to different types.
        ConnectorTransaction hiveTxn = new NoOpConnectorTransaction(70099L, "HIVE");
        HiveConnectorMetadata md = new HiveConnectorMetadata(null, HiveTestProperties.minimal(), new FakeConnectorContext(),
                SUPPLIER_MUST_NOT_BE_USED,
                handle -> new SiblingConnector("iceberg", siblingConnector)) {
            @Override
            public ConnectorTransaction beginTransaction(ConnectorSession session) {
                return hiveTxn;
            }
        };

        Assertions.assertSame(hiveTxn, md.beginTransaction(session, hiveHandle()),
                "a hive handle must open the connector-level (hive) transaction, not the sibling's");
        Assertions.assertEquals(0, siblingConnector.getMetadataCount,
                "a hive handle must never build/consult the iceberg sibling to open a transaction");
        Assertions.assertTrue(siblingMetadata.calls.isEmpty(), "the sibling must not be forwarded a hive handle");
    }

    /** The pin of a statement that reads an iceberg table: its latest snapshot, with the schema retained. */
    private static final ConnectorMvccSnapshot PINNED_SNAPSHOT =
            ConnectorMvccSnapshot.builder().snapshotId(7L).schemaId(3L).retainSchema(true).build();

    /**
     * The schema each getTableSchema overload returns for the foreign handle, keyed by the overload. fe-core reads
     * a table's per-table capabilities from the snapshot overload's schema in every statement that pins the table
     * (explicit time travel, and every read of an iceberg table, whose latest-snapshot pin retains its schema) and
     * from the latest-schema overload's otherwise, so what a delegated schema inherits must hold for both.
     */
    private Map<String, ConnectorTableSchema> schemasFromBothOverloads(HiveConnectorMetadata md) {
        Map<String, ConnectorTableSchema> schemas = new LinkedHashMap<>();
        schemas.put("getTableSchema(session, handle)", md.getTableSchema(session, foreignHandle));
        schemas.put("getTableSchema(session, handle, snapshot)",
                md.getTableSchema(session, foreignHandle, PINNED_SNAPSHOT));
        return schemas;
    }

    @Test
    public void foreignHandleSchemaReflectsSiblingScanCapabilitiesAsPerTableMarker() {
        // Option C: fe-core's PluginDrivenExternalTable.hasCapability reads only the CATALOG (hive) connector,
        // never the embedded sibling — so the hive gateway must reflect the sibling's connector-wide scan
        // capabilities onto the delegated schema as a per-table marker, or an iceberg-on-HMS table silently loses
        // auto-analyze / Top-N lazy / nested-column prune / storage predicate pruning (all declared connector-wide).
        // MUTATION: dropping the reflection -> the returned schema carries no marker -> the embedded table drops the
        // capabilities post-flip -> red here. Dropping it from the snapshot overload alone is red too: every
        // statement reading an iceberg-on-HMS table would then plan without them.
        Set<ConnectorCapability> siblingCaps = EnumSet.of(
                ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE,
                ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE,
                ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE,
                ConnectorCapability.SUPPORTS_FIELD_ID_ACCESS_PATH,
                ConnectorCapability.SUPPORTS_STORAGE_PREDICATE_PRUNING,
                ConnectorCapability.SUPPORTS_WRITE_ONLY_DEFAULTS);
        HiveConnectorMetadata md = new HiveConnectorMetadata(null, HiveTestProperties.minimal(), new FakeConnectorContext(),
                SUPPLIER_MUST_NOT_BE_USED,
                handle -> new SiblingConnector("iceberg",
                        new CapabilityDeclaringSiblingConnector(siblingCaps)));

        for (Map.Entry<String, ConnectorTableSchema> entry : schemasFromBothOverloads(md).entrySet()) {
            String overload = entry.getKey();
            ConnectorTableSchema schema = entry.getValue();
            Set<ConnectorCapability> reflected = schema.getTableCapabilities();
            Assertions.assertTrue(reflected.contains(ConnectorCapability.SUPPORTS_WRITE_ONLY_DEFAULTS),
                    overload + ": an iceberg-on-HMS table must inherit write-only defaults, or DEFAULT(column) on "
                            + "it answers NULL from the read schema");
            Assertions.assertTrue(reflected.contains(ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE),
                    overload + ": auto-analyze must survive the delegation as a per-table capability");
            Assertions.assertTrue(reflected.contains(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE),
                    overload + ": Top-N lazy must survive the delegation as a per-table capability");
            Assertions.assertTrue(reflected.contains(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE),
                    overload + ": nested-column prune must survive the delegation as a per-table capability");
            Assertions.assertTrue(reflected.contains(ConnectorCapability.SUPPORTS_FIELD_ID_ACCESS_PATH),
                    overload + ": an iceberg-on-HMS table must inherit the field-id access path capability, or "
                            + "its nested access paths stay name-based while BE matches them by iceberg field id");
            Assertions.assertTrue(reflected.contains(ConnectorCapability.SUPPORTS_STORAGE_PREDICATE_PRUNING),
                    overload + ": storage predicate pruning must survive the delegation as a per-table capability");
            Assertions.assertEquals("sibling-generation", schema.getWriteMetadataIdentity(),
                    overload + ": capability reflection must not discard the sibling's write-generation fence");
        }
    }

    @Test
    public void snapshotOverloadForwardsThePinAndResolvesTheOwnerOnce() {
        // The snapshot overload must hand the sibling the statement's own pin (a schema at another snapshot would
        // describe other columns) and, like the latest-schema overload, resolve the owning sibling once for both
        // the schema build and the capability read.
        // MUTATION: asking the sibling for its latest schema instead -> the pin never reaches it -> red; resolving
        // the owner a second time for the capability read -> red on the count.
        CapabilityDeclaringSiblingConnector sibling = new CapabilityDeclaringSiblingConnector(
                EnumSet.of(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE_WITH_SPLIT_CHECK));
        AtomicInteger resolutions = new AtomicInteger();
        HiveConnectorMetadata md = new HiveConnectorMetadata(null, HiveTestProperties.minimal(), new FakeConnectorContext(),
                SUPPLIER_MUST_NOT_BE_USED,
                handle -> {
                    resolutions.incrementAndGet();
                    return new SiblingConnector("paimon", sibling);
                });

        ConnectorTableSchema schema = md.getTableSchema(session, foreignHandle, PINNED_SNAPSHOT);

        Assertions.assertEquals(Collections.singletonList("getTableSchemaAtSnapshot"), sibling.metadata.calls,
                "the snapshot overload must ask the sibling for its schema at the pin, not its latest schema");
        Assertions.assertSame(PINNED_SNAPSHOT, sibling.metadata.lastSchemaSnapshot,
                "the sibling must receive the statement's pin unchanged");
        Assertions.assertEquals(EnumSet.of(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE_WITH_SPLIT_CHECK),
                schema.getTableCapabilities(), "the schema at the pin inherits the sibling's capability");
        Assertions.assertEquals(1, resolutions.get(),
                "the owning sibling is resolved once for the schema build and the capability read");
    }

    @Test
    public void foreignHandleSchemaReflectsOnlyThePerTableResolvedCapabilitySubset() {
        // WHY: fe-core resolves only a FIXED subset of capabilities per-table; every other one is answered
        // catalog-wide and a marker entry for it is discarded unread. Reflecting the sibling's WHOLE set would
        // therefore leave an iceberg-on-HMS table's SHOW CREATE TABLE / view / sort-order behaviour hanging on an
        // implementation detail (how narrowly the engine happens to read the marker) instead of on an explicit
        // decision here. The gateway reflects SIBLING_INHERITABLE_CAPABILITIES and nothing else.
        // MUTATION: widening the reflection back to owner.getCapabilities() -> the marker gains SHOW_CREATE_DDL /
        // SORT_ORDER -> red here, and an engine-side widening would silently change delegated-table behaviour.
        Set<ConnectorCapability> siblingCaps = EnumSet.of(
                ConnectorCapability.SUPPORTS_SHOW_CREATE_DDL,
                ConnectorCapability.SUPPORTS_SORT_ORDER,
                ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE);
        HiveConnectorMetadata md = new HiveConnectorMetadata(null, HiveTestProperties.minimal(), new FakeConnectorContext(),
                SUPPLIER_MUST_NOT_BE_USED,
                handle -> new SiblingConnector("iceberg",
                        new CapabilityDeclaringSiblingConnector(siblingCaps)));

        schemasFromBothOverloads(md).forEach((overload, schema) -> Assertions.assertEquals(
                EnumSet.of(ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE), schema.getTableCapabilities(),
                overload + ": only the per-table-resolved subset may be reflected onto a delegated table"));

        // A NON-empty sibling declaring none of the subset must inherit nothing.
        HiveConnectorMetadata noneInheritable = new HiveConnectorMetadata(null, HiveTestProperties.minimal(),
                new FakeConnectorContext(), SUPPLIER_MUST_NOT_BE_USED,
                handle -> new SiblingConnector("iceberg",
                        new CapabilityDeclaringSiblingConnector(
                        EnumSet.of(ConnectorCapability.SUPPORTS_VIEW, ConnectorCapability.SUPPORTS_MVCC_SNAPSHOT))));
        schemasFromBothOverloads(noneInheritable).forEach((overload, schema) -> Assertions.assertTrue(
                schema.getTableCapabilities().isEmpty(),
                overload + ": a sibling declaring only catalog-wide capabilities must contribute no per-table "
                        + "capability"));
    }

    @Test
    public void foreignHandleSchemaInheritsNoCapabilityWhenSiblingDeclaresNone() {
        // A sibling declaring an EMPTY capability set contributes no capability: the gateway still rebuilds the
        // schema to name its owner (foreignHandleSchemaCarriesTheOwnersSchemaCachePolicy below), but stamps no
        // marker. The sibling-declares-only-catalog-wide-capabilities case is pinned in
        // foreignHandleSchemaReflectsOnlyThePerTableResolvedCapabilitySubset above.
        HiveConnectorMetadata md = withSibling(); // RecordingSiblingConnector declares no capabilities
        schemasFromBothOverloads(md).forEach((overload, schema) -> Assertions.assertTrue(
                schema.getTableCapabilities().isEmpty(),
                overload + ": nothing inherited when the sibling declares no capabilities"));
    }

    @Test
    public void foreignHandleSchemaCarriesTheOwnersSchemaCachePolicy() {
        // fe-core keeps a delegated table's schema by the policy on its Delegation, entry by entry: a policy of 0
        // is not retained, -1 keeps it until REFRESH without reloads, and a positive one is that entry's TTL unless
        // the catalog sets one. An iceberg-on-HMS table thus follows meta.cache.iceberg.table.* as it does in an
        // iceberg catalog, while the hive tables next to it keep the catalog's TTL. Iceberg cannot be created
        // through this catalog, so naming it as the owner must still not render its full CREATE DDL.
        // MUTATION: naming the owner only for DELEGATED_ENGINES (paimon) -> the iceberg schemas carry none -> red
        // on both overloads; DESC then stays stale for the catalog's schema TTL after an external schema change.
        for (OptionalLong ttl : Arrays.asList(OptionalLong.of(0L), OptionalLong.of(-1L), OptionalLong.of(60L),
                OptionalLong.empty())) {
            HiveConnectorMetadata md = new HiveConnectorMetadata(null, HiveTestProperties.minimal(),
                    new FakeConnectorContext(), SUPPLIER_MUST_NOT_BE_USED,
                    handle -> new SiblingConnector("iceberg", new CapabilityDeclaringSiblingConnector(
                            EnumSet.of(ConnectorCapability.SUPPORTS_SHOW_CREATE_DDL), ttl)));
            schemasFromBothOverloads(md).forEach((overload, schema) -> {
                Assertions.assertEquals(new ConnectorTableSchema.Delegation("iceberg", ttl), schema.getDelegation(),
                        overload + ": the iceberg owner and its schema-cache TTL " + ttl + " must reach fe-core");
                Assertions.assertTrue(schema.getTableCapabilities().isEmpty(),
                        overload + ": an engine that cannot be created here must not render the full CREATE DDL");
                Assertions.assertEquals("sibling-generation", schema.getWriteMetadataIdentity(),
                        overload + ": naming the owner must not discard the sibling's write-generation fence");
            });
        }

        // A sibling without a policy is named too, with none, so its tables keep the catalog's schema TTL.
        HiveConnectorMetadata hudi = new HiveConnectorMetadata(null, HiveTestProperties.minimal(),
                new FakeConnectorContext(), SUPPLIER_MUST_NOT_BE_USED,
                handle -> new SiblingConnector("hudi", siblingConnector));
        schemasFromBothOverloads(hudi).forEach((overload, schema) -> Assertions.assertEquals(
                new ConnectorTableSchema.Delegation("hudi", OptionalLong.empty()), schema.getDelegation(),
                overload + ": a sibling without a schema-cache policy leaves the catalog's TTL in charge"));
    }

    // ============== per-statement sibling-metadata funnel (HMS heterogeneous gateway) ==============
    // Within one statement, the gateway obtains ONE sibling ConnectorMetadata per (catalogId, owner) and reuses it
    // across every forward (read / scan / DDL / MVCC / the write-transaction open), keyed
    // "metadata:<catalogId>:<ownerLabel>" on the session's per-statement scope — mirroring fe-core's own funnel for
    // a plain connector. RecordingSiblingConnector.getMetadataCount is the load count.

    @Test
    public void liveScopeSharesOneSiblingMetadataAcrossEveryForwardIncludingTheWriteTxn() {
        // Many read forwards (including the getTableSchema stray) + the per-handle beginTransaction open, all in one
        // statement -> the sibling is built ONCE and every forward (reads AND the write transaction) reuses it.
        // MUTATION: not memoizing -> a build per forward -> count > 1 -> red.
        HiveConnectorMetadata md = withSibling();
        ConnectorSession live = new ScopeSession(1L, "q1", new TestStatementScope());

        md.getColumnHandles(live, foreignHandle);
        md.listPartitionNames(live, foreignHandle);
        md.getTableSchema(live, foreignHandle);
        md.beginTransaction(live, foreignHandle);

        Assertions.assertEquals(1, siblingConnector.getMetadataCount,
                "one sibling metadata per (catalog, owner) per statement — reads and the write txn share it");
    }

    @Test
    public void noneScopeBuildsAFreshSiblingMetadataEachForward() {
        // No live statement scope (offline / no ConnectContext): the funnel factory runs on every forward, exactly
        // as before the funnel existed. This is the byte-equivalence guard for the NONE path.
        HiveConnectorMetadata md = withSibling();

        md.getColumnHandles(session, foreignHandle);
        md.listPartitionNames(session, foreignHandle);
        md.getColumnHandles(session, foreignHandle);

        Assertions.assertEquals(3, siblingConnector.getMetadataCount,
                "NONE scope -> the sibling metadata factory runs on every forward (pre-funnel behavior)");
    }

    @Test
    public void byTypeDivertAndByHandleForwardShareOneSiblingMetadata() {
        // The getTableHandle divert asks the sibling BY TYPE (icebergSiblingMetadata) before any handle exists; the
        // later per-handle forwards resolve BY HANDLE. Both must mint the SAME funnel key for the same owner (the
        // by-TYPE literal label == the by-HANDLE resolver-arm label), or the statement would hold two sibling
        // metadata instances. Wire the iceberg by-TYPE supplier to the SAME recording connector the resolver
        // returns, then drive both paths under one live scope. MUTATION: mismatched labels -> two builds -> red.
        HiveConnectorMetadata md = new HiveConnectorMetadata(null, HiveTestProperties.minimal(), new FakeConnectorContext(),
                type -> new SiblingConnector(type.connectorType(), siblingConnector),
                handle -> new SiblingConnector("iceberg", siblingConnector));
        ConnectorSession live = new ScopeSession(1L, "q1", new TestStatementScope());

        md.siblingFor(HiveTableType.ICEBERG).forward(live, metadata -> null);
        md.getColumnHandles(live, foreignHandle);   // by-HANDLE (per-handle forward)

        Assertions.assertEquals(1, siblingConnector.getMetadataCount,
                "the by-TYPE divert and the by-HANDLE forward key the same owner -> one shared sibling metadata");
    }

    @Test
    public void differentCatalogIdIsolatesTheSiblingMetadata() {
        // A statement joining two heterogeneous HMS catalogs shares one scope map; the catalog id in the key keeps
        // each catalog's sibling metadata isolated. MUTATION: dropping catalogId from the key -> the two collide.
        HiveConnectorMetadata md = withSibling();
        TestStatementScope scope = new TestStatementScope();

        md.getColumnHandles(new ScopeSession(1L, "q1", scope), foreignHandle);
        md.getColumnHandles(new ScopeSession(2L, "q1", scope), foreignHandle);

        Assertions.assertEquals(2, siblingConnector.getMetadataCount,
                "a different catalog id keys a different sibling metadata (no cross-catalog collapse)");
    }

    @Test
    public void icebergAndHudiSiblingsAreIsolatedWithinAStatement() {
        // The whole point of the owner label: iceberg-on-HMS and hudi-on-HMS tables of ONE gateway share a catalog
        // id, so ONLY the label ("iceberg" vs "hudi") keeps their metadata entries apart. Each owner is built once
        // and never collapses onto the other. MUTATION: a shared (label-less) key -> one owner's metadata serves
        // the other -> a count is 0 while the other is 2 -> red.
        RecordingSiblingConnector hudiConnector = new RecordingSiblingConnector(new RecordingSiblingMetadata());
        ForeignHandle hudiHandle = new ForeignHandle();
        HiveConnectorMetadata md = new HiveConnectorMetadata(null, HiveTestProperties.minimal(), new FakeConnectorContext(),
                SUPPLIER_MUST_NOT_BE_USED,
                handle -> handle == hudiHandle
                        ? new SiblingConnector("hudi", hudiConnector)
                        : new SiblingConnector("iceberg", siblingConnector));
        ConnectorSession live = new ScopeSession(1L, "q1", new TestStatementScope());

        md.getColumnHandles(live, foreignHandle);   // iceberg owner
        md.getColumnHandles(live, hudiHandle);       // hudi owner
        md.getColumnHandles(live, foreignHandle);   // iceberg owner again -> reuse

        Assertions.assertEquals(1, siblingConnector.getMetadataCount,
                "the iceberg owner is built once under its label");
        Assertions.assertEquals(1, hudiConnector.getMetadataCount,
                "the hudi owner is isolated under its own label and built once (never collapsed onto iceberg)");
    }

    private static void assertThrowsMessage(Executable exec, String expectedMessage) {
        DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class, exec);
        Assertions.assertEquals(expectedMessage, e.getMessage(),
                "the hive branch must reproduce the exact inherited SPI-default message");
    }

    /** A sibling {@link Connector} whose getMetadata hands back the recording metadata and counts the calls. */
    private static final class RecordingSiblingConnector implements Connector {
        private final ConnectorMetadata metadata;
        private int getMetadataCount;

        RecordingSiblingConnector(ConnectorMetadata metadata) {
            this.metadata = metadata;
        }

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            getMetadataCount++;
            return metadata;
        }
    }

    /**
     * A sibling {@link Connector} declaring a fixed capability set and schema-cache TTL override; its metadata
     * returns a marker-less schema.
     */
    private static final class CapabilityDeclaringSiblingConnector implements Connector {
        private final Set<ConnectorCapability> caps;
        private final OptionalLong schemaCacheTtlSecond;
        private final RecordingSiblingMetadata metadata = new RecordingSiblingMetadata();

        CapabilityDeclaringSiblingConnector(Set<ConnectorCapability> caps) {
            this(caps, OptionalLong.empty());
        }

        CapabilityDeclaringSiblingConnector(Set<ConnectorCapability> caps, OptionalLong schemaCacheTtlSecond) {
            this.caps = caps;
            this.schemaCacheTtlSecond = schemaCacheTtlSecond;
        }

        @Override
        public Set<ConnectorCapability> getCapabilities() {
            return caps;
        }

        @Override
        public OptionalLong schemaCacheTtlSecondOverride() {
            return schemaCacheTtlSecond;
        }

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            return metadata;
        }
    }

    /** Records each forwarded method name and returns distinguishable sentinels. */
    private static final class RecordingSiblingMetadata implements ConnectorMetadata {
        static final ConnectorTableHandle SIBLING_HANDLE = new ForeignHandle();
        static final ConnectorTransaction SIBLING_TXN = new NoOpConnectorTransaction(4243L, "ICEBERG");
        static final long SENTINEL_SIZE = 4242L;
        static final long SENTINEL_SNAPSHOT_ID = 99L;
        static final long SENTINEL_DELETED_ROWS = 31L;
        static final List<Long> SENTINEL_FILE_SIZES = Collections.unmodifiableList(Arrays.asList(7L, 11L));
        static final List<ConnectorExpression> SIBLING_PREDICATES = Collections.singletonList(
                new ConnectorColumnRef("sibling-pred", ConnectorType.of("STRING")));

        // The exact set + order of forwarded methods the foreign-handle test drives (a Rule-9 completeness lock:
        // dropping a guard, or adding one that should not forward, changes this list and fails the test).
        static final List<String> EXPECTED_METHODS = Collections.unmodifiableList(Arrays.asList(
                "getTableSchema", "getColumnHandles", "getTableStatistics", "getColumnStatistics",
                "estimateDataSizeByListingFiles",
                "applyFilter", "listPartitionNames", "listPartitions",
                "beginQuerySnapshot", "getTableFreshness", "getPartitionFreshnessMillis",
                "getPartitionsFreshnessMillis", "dropTable",
                "truncateTable", "listFileSizes",
                "getTableSchemaAtSnapshot", "getMvccPartitionView", "resolveTimeTravel",
                "applySnapshot", "getSyntheticScanPredicates", "applyRewriteFileScope",
                "canFetchTopNColumnsByRowId", "applyTopnLazyMaterialization",
                "listSupportedSysTables", "getSysTableHandle",
                "isPartitionValuesSysTable", "listsPartitionsAtSnapshot", "restorePartitionValuesSnapshot"));

        // The exact set + order of ALTER-DDL / validate methods the foreign-handle write test drives (Rule-9
        // completeness lock for §4.4 W1: dropping a guard, or adding one that should not forward, fails the test).
        static final List<String> EXPECTED_WRITE_METHODS = Collections.unmodifiableList(Arrays.asList(
                "renameTable", "setTableProperties", "addColumn", "addColumns", "dropColumn", "renameColumn",
                "modifyColumn", "reorderColumns", "addNestedColumn", "dropNestedColumn", "renameNestedColumn",
                "modifyNestedColumn", "modifyColumnComment",
                "createOrReplaceBranch", "createOrReplaceTag", "dropBranch", "dropTag",
                "addPartitionField", "dropPartitionField", "replacePartitionField",
                "validateRowLevelDmlMode", "validateStaticPartitionColumns", "validateWritePartitionNames",
                "deleteUsingMetadata"));

        final List<String> calls = new ArrayList<>();
        ConnectorMvccSnapshot lastSchemaSnapshot;
        ConnectorSession lastRestoreSession;
        ConnectorTableHandle lastRestoreHandle;
        ConnectorMvccSnapshot restoredSnapshot;
        ConnectorExpression lastDeletePredicate;
        String lastBoundWriteMetadataIdentity;
        BooleanSupplier lastCancellation;
        final Optional<FilterApplicationResult<ConnectorTableHandle>> filterResult =
                Optional.of(new FilterApplicationResult<>(SIBLING_HANDLE, null, false));

        @Override
        public ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle handle) {
            calls.add("getTableSchema");
            return new ConnectorTableSchema("sibling", Collections.emptyList(), "iceberg", Collections.emptyMap(),
                    Collections.emptySet(), "sibling-generation");
        }

        @Override
        public ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle handle,
                ConnectorMvccSnapshot snapshot) {
            calls.add("getTableSchemaAtSnapshot");
            lastSchemaSnapshot = snapshot;
            return new ConnectorTableSchema("sibling", Collections.emptyList(), "iceberg", Collections.emptyMap(),
                    Collections.emptySet(), "sibling-generation");
        }

        @Override
        public Map<String, ConnectorColumnHandle> getColumnHandles(ConnectorSession session,
                ConnectorTableHandle handle) {
            calls.add("getColumnHandles");
            return Collections.emptyMap();
        }

        @Override
        public Map<String, ConnectorColumnHandle> getColumnHandles(ConnectorSession session,
                ConnectorTableHandle handle, ConnectorMvccSnapshot snapshot) {
            calls.add("getColumnHandlesAtSnapshot");
            lastSchemaSnapshot = snapshot;
            return Collections.emptyMap();
        }

        @Override
        public Optional<ConnectorTableStatistics> getTableStatistics(ConnectorSession session,
                ConnectorTableHandle handle) {
            calls.add("getTableStatistics");
            return Optional.of(new ConnectorTableStatistics(1L, 2L));
        }

        @Override
        public Optional<ConnectorColumnStatistics> getColumnStatistics(ConnectorSession session,
                ConnectorTableHandle handle, String columnName) {
            calls.add("getColumnStatistics");
            return Optional.empty();
        }

        @Override
        public long estimateDataSizeByListingFiles(ConnectorSession session, ConnectorTableHandle handle) {
            calls.add("estimateDataSizeByListingFiles");
            return SENTINEL_SIZE;
        }


        @Override
        public Optional<FilterApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session,
                ConnectorTableHandle handle, ConnectorFilterConstraint constraint) {
            calls.add("applyFilter");
            return filterResult;
        }

        @Override
        public List<String> listPartitionNames(ConnectorSession session, ConnectorTableHandle handle) {
            calls.add("listPartitionNames");
            return Collections.singletonList("sibling-part");
        }

        @Override
        public List<ConnectorPartitionInfo> listPartitions(ConnectorSession session, ConnectorTableHandle handle,
                Optional<ConnectorExpression> filter) {
            calls.add("listPartitions");
            return Collections.emptyList();
        }

        @Override
        public Optional<ConnectorMvccSnapshot> beginQuerySnapshot(ConnectorSession session,
                ConnectorTableHandle handle) {
            calls.add("beginQuerySnapshot");
            return Optional.of(ConnectorMvccSnapshot.builder().snapshotId(SENTINEL_SNAPSHOT_ID).build());
        }

        @Override
        public Optional<ConnectorTableFreshness> getTableFreshness(ConnectorSession session,
                ConnectorTableHandle handle) {
            calls.add("getTableFreshness");
            return Optional.empty();
        }

        @Override
        public OptionalLong getPartitionFreshnessMillis(ConnectorSession session, ConnectorTableHandle handle,
                String partitionName) {
            calls.add("getPartitionFreshnessMillis");
            return OptionalLong.of(55L);
        }

        @Override
        public Map<String, Long> getPartitionsFreshnessMillis(ConnectorSession session,
                ConnectorTableHandle handle, List<String> partitionNames) {
            calls.add("getPartitionsFreshnessMillis");
            return Collections.singletonMap(partitionNames.get(0), 55L);
        }

        @Override
        public void dropTable(ConnectorSession session, ConnectorTableHandle handle) {
            calls.add("dropTable");
        }

        @Override
        public void truncateTable(ConnectorSession session, ConnectorTableHandle handle, List<String> partitions) {
            calls.add("truncateTable");
        }

        @Override
        public ConnectorTransaction beginTransaction(ConnectorSession session, ConnectorTableHandle handle) {
            calls.add("beginTransaction");
            return SIBLING_TXN;
        }

        @Override
        public Optional<ConnectorMvccPartitionView> getMvccPartitionView(ConnectorSession session,
                ConnectorTableHandle handle) {
            calls.add("getMvccPartitionView");
            return Optional.empty();
        }

        @Override
        public Optional<ConnectorMvccSnapshot> resolveTimeTravel(ConnectorSession session,
                ConnectorTableHandle handle, ConnectorTimeTravelSpec spec) {
            calls.add("resolveTimeTravel");
            return Optional.empty();
        }

        @Override
        public ConnectorTableHandle applySnapshot(ConnectorSession session, ConnectorTableHandle handle,
                ConnectorMvccSnapshot snapshot) {
            calls.add("applySnapshot");
            return SIBLING_HANDLE;
        }

        @Override
        public List<ConnectorExpression> getSyntheticScanPredicates(ConnectorSession session,
                ConnectorTableHandle handle, ConnectorMvccSnapshot snapshot) {
            calls.add("getSyntheticScanPredicates");
            return SIBLING_PREDICATES;
        }

        @Override
        public ConnectorTableHandle applyRewriteFileScope(ConnectorSession session, ConnectorTableHandle handle,
                Set<String> rawDataFilePaths) {
            calls.add("applyRewriteFileScope");
            return SIBLING_HANDLE;
        }

        @Override
        public boolean canFetchTopNColumnsByRowId(ConnectorSession session, ConnectorTopNScan scan) {
            calls.add("canFetchTopNColumnsByRowId");
            Assertions.assertEquals(List.of("sort", "payload"), scan.projectedColumns());
            return false;
        }

        @Override
        public ConnectorTableHandle applyTopnLazyMaterialization(ConnectorSession session,
                ConnectorTableHandle handle, List<String> lazyColumns) {
            Assertions.assertEquals(List.of("payload"), lazyColumns);
            calls.add("applyTopnLazyMaterialization");
            return SIBLING_HANDLE;
        }

        @Override
        public List<String> listSupportedSysTables(ConnectorSession session, ConnectorTableHandle baseTableHandle) {
            calls.add("listSupportedSysTables");
            return Collections.singletonList("snapshots");
        }

        @Override
        public Optional<ConnectorTableHandle> getSysTableHandle(ConnectorSession session,
                ConnectorTableHandle baseTableHandle, String sysName) {
            calls.add("getSysTableHandle");
            return Optional.of(SIBLING_HANDLE);
        }

        @Override
        public boolean isPartitionValuesSysTable(ConnectorSession session,
                ConnectorTableHandle baseTableHandle, String sysName) {
            calls.add("isPartitionValuesSysTable");
            // A distinctive true (hive's own logic would say false for "snapshots") proves the divert.
            return true;
        }

        @Override
        public List<Long> listFileSizes(ConnectorSession session, ConnectorTableHandle handle) {
            calls.add("listFileSizes");
            // Distinctive: hive answers an empty list for a non-HIVE table type.
            return SENTINEL_FILE_SIZES;
        }

        @Override
        public boolean listsPartitionsAtSnapshot(ConnectorSession session, ConnectorTableHandle handle) {
            calls.add("listsPartitionsAtSnapshot");
            // Distinctive: hive answers a hard-coded false, having no time travel of its own.
            return true;
        }

        @Override
        public ConnectorMvccSnapshot restorePartitionValuesSnapshot(ConnectorSession session,
                ConnectorTableHandle handle, long snapshotId, long schemaId, String fingerprint) {
            calls.add("restorePartitionValuesSnapshot");
            lastRestoreSession = session;
            lastRestoreHandle = handle;
            restoredSnapshot = ConnectorMvccSnapshot.builder().snapshotId(snapshotId).schemaId(schemaId)
                    .partitionValuesFingerprint(fingerprint).build();
            return restoredSnapshot;
        }

        // ---- §4.4 W1: ALTER-DDL mutators + write validators (the write-delegation surface) ----

        @Override
        public void renameTable(ConnectorSession session, ConnectorTableHandle handle, String newName) {
            calls.add("renameTable");
        }

        @Override
        public void setTableProperties(ConnectorSession session, ConnectorTableHandle handle,
                Map<String, String> properties) {
            calls.add("setTableProperties");
        }

        @Override
        public void addColumn(ConnectorSession session, ConnectorTableHandle handle, ConnectorColumn column,
                ConnectorColumnPosition position) {
            calls.add("addColumn");
        }

        @Override
        public void addColumns(ConnectorSession session, ConnectorTableHandle handle, List<ConnectorColumn> columns) {
            calls.add("addColumns");
        }

        @Override
        public void dropColumn(ConnectorSession session, ConnectorTableHandle handle, String columnName) {
            calls.add("dropColumn");
        }

        @Override
        public void renameColumn(ConnectorSession session, ConnectorTableHandle handle, String oldName,
                String newName) {
            calls.add("renameColumn");
        }

        @Override
        public void modifyColumn(ConnectorSession session, ConnectorTableHandle handle, ConnectorColumn column,
                ConnectorColumnPosition position) {
            calls.add("modifyColumn");
        }

        @Override
        public void reorderColumns(ConnectorSession session, ConnectorTableHandle handle, List<String> newOrder) {
            calls.add("reorderColumns");
        }

        @Override
        public void addNestedColumn(ConnectorSession session, ConnectorTableHandle handle, ConnectorColumnPath path,
                ConnectorColumn column, ConnectorColumnPosition position) {
            calls.add("addNestedColumn");
        }

        @Override
        public void dropNestedColumn(ConnectorSession session, ConnectorTableHandle handle,
                ConnectorColumnPath path) {
            calls.add("dropNestedColumn");
        }

        @Override
        public void renameNestedColumn(ConnectorSession session, ConnectorTableHandle handle,
                ConnectorColumnPath path, String newName) {
            calls.add("renameNestedColumn");
        }

        @Override
        public void modifyNestedColumn(ConnectorSession session, ConnectorTableHandle handle,
                ConnectorColumnPath path, ConnectorColumn column, ConnectorColumnPosition position) {
            calls.add("modifyNestedColumn");
        }

        @Override
        public void modifyColumnComment(ConnectorSession session, ConnectorTableHandle handle,
                ConnectorColumnPath path, String comment) {
            calls.add("modifyColumnComment");
        }

        @Override
        public void createOrReplaceBranch(ConnectorSession session, ConnectorTableHandle handle,
                BranchChange branch) {
            calls.add("createOrReplaceBranch");
        }

        @Override
        public void createOrReplaceTag(ConnectorSession session, ConnectorTableHandle handle, TagChange tag) {
            calls.add("createOrReplaceTag");
        }

        @Override
        public void dropBranch(ConnectorSession session, ConnectorTableHandle handle, DropRefChange branch) {
            calls.add("dropBranch");
        }

        @Override
        public void dropTag(ConnectorSession session, ConnectorTableHandle handle, DropRefChange tag) {
            calls.add("dropTag");
        }

        @Override
        public void addPartitionField(ConnectorSession session, ConnectorTableHandle handle,
                PartitionFieldChange change) {
            calls.add("addPartitionField");
        }

        @Override
        public void dropPartitionField(ConnectorSession session, ConnectorTableHandle handle,
                PartitionFieldChange change) {
            calls.add("dropPartitionField");
        }

        @Override
        public void replacePartitionField(ConnectorSession session, ConnectorTableHandle handle,
                PartitionFieldChange change) {
            calls.add("replacePartitionField");
        }

        @Override
        public void validateRowLevelDmlMode(ConnectorSession session, ConnectorTableHandle handle,
                WriteOperation op) {
            calls.add("validateRowLevelDmlMode");
        }

        @Override
        public void validateStaticPartitionColumns(ConnectorSession session, ConnectorTableHandle handle,
                List<String> staticPartitionColumnNames) {
            calls.add("validateStaticPartitionColumns");
        }

        @Override
        public void validateWritePartitionNames(ConnectorSession session, ConnectorTableHandle handle,
                List<String> partitionNames) {
            calls.add("validateWritePartitionNames");
        }

        @Override
        public OptionalLong deleteUsingMetadata(ConnectorSession session, ConnectorTableHandle handle,
                Optional<ConnectorExpression> predicate, String boundWriteMetadataIdentity,
                BooleanSupplier isCancelled) {
            calls.add("deleteUsingMetadata");
            lastDeletePredicate = predicate.orElse(null);
            lastBoundWriteMetadataIdentity = boundWriteMetadataIdentity;
            lastCancellation = isCancelled;
            return OptionalLong.of(SENTINEL_DELETED_ROWS);
        }
    }
}
