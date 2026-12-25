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

import org.apache.doris.connector.spi.ConnectorViewDialectChange;
import org.apache.doris.connector.spi.ConnectorViewDialectChange.Operation;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.BaseView;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.ImmutableViewVersion;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.ViewBuilder;
import org.apache.iceberg.view.ViewHistoryEntry;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewOperations;
import org.apache.iceberg.view.ViewRepresentation;
import org.apache.iceberg.view.ViewVersion;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * {@code ALTER VIEW ... ADD/MODIFY DIALECT} in the Iceberg connector ({@link IcebergConnectorMetadata#alterViewDialect},
 * {@link IcebergViewDialectWriter}), against Iceberg's in-memory catalog, whose view commit swaps the metadata location
 * only while it is still the one the commit started from, as a Hive Metastore commit does. The view is read through
 * the connector to get the version a statement validates against, as fe-core does.
 */
public class IcebergViewDialectWriterTest {
    private static final Map<String, String> HMS_DIALECT = Map.of("iceberg.catalog.type", "hms",
            "iceberg.view.dialect-mode", "true");
    private static final TableIdentifier VIEW = TableIdentifier.of("db1", "v1");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "customer_id", Types.LongType.get()),
            Types.NestedField.optional(2, "amount", Types.DecimalType.of(20, 2), "total amount"));
    private static final String SPARK_SQL = "SELECT customer_id, SUM(amount) AS amount FROM orders GROUP BY customer_id";
    private static final String TRINO_SQL = "SELECT customer_id, sum(amount) AS amount FROM orders GROUP BY 1";
    private static final String DORIS_SQL =
            "SELECT customer_id, CAST(SUM(amount) AS DECIMAL(20, 2)) AS amount FROM orders GROUP BY customer_id";

    private InMemoryCatalog catalog;

    @BeforeEach
    public void setUp() {
        catalog = new InMemoryCatalog();
        catalog.initialize("spark_cat", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "/warehouse"));
        catalog.createNamespace(Namespace.of("db1"));
    }

    /** Creates the view as Spark would, with these SQL representations in this order. */
    private void createView(ViewRepresentation... representations) {
        ViewBuilder builder = catalog.buildView(VIEW)
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.of("db1"))
                .withDefaultCatalog("spark_cat")
                .withProperty("comment", "written by spark");
        for (ViewRepresentation representation : representations) {
            SQLViewRepresentation sql = (SQLViewRepresentation) representation;
            builder = builder.withQuery(sql.dialect(), sql.sql());
        }
        builder.create();
    }

    private ViewOperations operations() {
        return ((BaseView) catalog.loadView(VIEW)).operations();
    }

    private ViewMetadata current() {
        return operations().current();
    }

    /**
     * Commits a new current version with these representations, as another engine replacing the view would. Iceberg
     * refuses a version that loses a dialect of the current one, so each call keeps them all.
     */
    private ViewMetadata commitAs(String engine, ViewRepresentation... representations) {
        ViewOperations operations = operations();
        ViewMetadata base = operations.current();
        ViewVersion next = ImmutableViewVersion.builder()
                .from(base.currentVersion())
                .versionId(base.versions().stream().mapToInt(ViewVersion::versionId).max().getAsInt() + 1)
                .timestampMillis(System.currentTimeMillis())
                .summary(Map.of("engine-name", engine))
                .representations(Arrays.asList(representations))
                .build();
        operations.commit(base, ViewMetadata.buildFrom(base).setCurrentVersion(next, base.schema()).build());
        return current();
    }

    private static ViewRepresentation sql(String dialect, String sql) {
        return ImmutableSQLViewRepresentation.builder().dialect(dialect).sql(sql).build();
    }

    private static List<String> sqlOf(ViewVersion version) {
        return version.representations().stream()
                .map(r -> ((SQLViewRepresentation) r).dialect() + ": " + ((SQLViewRepresentation) r).sql())
                .toList();
    }

    private IcebergConnectorMetadata metadata() {
        return metadata(lockingOps(), HMS_DIALECT);
    }

    /** The in-memory catalog's operations, standing in for an HMS catalog whose commits take the metastore lock. */
    private IcebergCatalogOps lockingOps() {
        return new IcebergCatalogOps.CatalogBackedIcebergCatalogOps(catalog) {
            @Override
            public boolean hmsLockEnabled() {
                return true;
            }
        };
    }

    private static IcebergConnectorMetadata metadata(IcebergCatalogOps ops, Map<String, String> properties) {
        return new IcebergConnectorMetadata(ops, IcebergCatalogProperties.of(properties),
                new RecordingConnectorContext());
    }

    /** The version a statement validates against: the connector's own read of the view. */
    private ConnectorViewMetadata.Version validated() {
        return metadata().getViewMetadata(null, "db1", "v1").version();
    }

    private static ConnectorViewDialectChange change(Operation operation, String sql,
            ConnectorViewMetadata.Version base) {
        return new ConnectorViewDialectChange(operation, "doris", sql, base, "doris", "doris-5.0.0-0123abc");
    }

    @Test
    public void addAppendsDorisSqlInANewVersionThatKeepsTheRestOfTheView() {
        // WHY: ADD must leave everything another engine relies on as it was, only appending the Doris SQL.
        // MUTATION: drop the other representations, put Doris first, take a new schema, reset the namespace or the
        // default catalog, keep the writer's summary, or reuse the version id -> red.
        createView(sql("spark", SPARK_SQL), sql("trino", TRINO_SQL));
        ViewMetadata before = current();
        metadata().alterViewDialect(null, "db1", "v1", change(Operation.ADD, DORIS_SQL, validated()));

        ViewMetadata after = current();
        ViewVersion version = after.currentVersion();
        Assertions.assertEquals(before.uuid(), after.uuid());
        Assertions.assertNotEquals(before.metadataFileLocation(), after.metadataFileLocation());
        Assertions.assertEquals(2, version.versionId());
        Assertions.assertEquals(List.of("spark: " + SPARK_SQL, "trino: " + TRINO_SQL, "doris: " + DORIS_SQL),
                sqlOf(version));
        Assertions.assertEquals(before.currentVersion().schemaId(), version.schemaId());
        Assertions.assertEquals(1, after.schemas().size());
        Assertions.assertEquals(2, after.schema().findField("amount").fieldId());
        Assertions.assertEquals("total amount", after.schema().findField("amount").doc());
        Assertions.assertEquals(Namespace.of("db1"), version.defaultNamespace());
        Assertions.assertEquals("spark_cat", version.defaultCatalog());
        Assertions.assertEquals("doris", version.summary().get("engine-name"));
        Assertions.assertEquals("doris-5.0.0-0123abc", version.summary().get("engine-version"));
        Assertions.assertTrue(version.summary().containsKey("iceberg-version"), version.summary().toString());
        Assertions.assertEquals(before.properties(), after.properties());
        Assertions.assertEquals(before.location(), after.location());
        // The version Spark wrote stays in the history.
        Assertions.assertEquals(List.of(1, 2), after.versions().stream().map(ViewVersion::versionId).sorted()
                .toList());
        Assertions.assertEquals(List.of(1, 2), after.history().stream().map(h -> h.versionId()).toList());
    }

    @Test
    public void modifyReplacesTheDorisSqlInPlaceUnderItsStoredSpelling() {
        // MUTATION: append instead of replacing, move it, or normalize the label to "doris" -> red.
        createView(sql("DoRiS", "SELECT 1"), sql("spark", SPARK_SQL));
        metadata().alterViewDialect(null, "db1", "v1", change(Operation.MODIFY, DORIS_SQL, validated()));

        ViewVersion version = current().currentVersion();
        Assertions.assertEquals(2, version.versionId());
        Assertions.assertEquals(List.of("DoRiS: " + DORIS_SQL, "spark: " + SPARK_SQL), sqlOf(version));
    }

    @Test
    public void versionIdsFollowTheHighestVersionNotTheCurrentOne() {
        // After a rollback the current version is not the highest; the SDK's own replace takes the highest + 1.
        createView(sql("spark", SPARK_SQL));
        commitAs("spark", sql("spark", "SELECT customer_id, 0 AS amount FROM orders"));
        ViewOperations operations = operations();
        ViewMetadata base = operations.current();
        operations.commit(base, ViewMetadata.buildFrom(base).setCurrentVersionId(1).build());
        metadata().alterViewDialect(null, "db1", "v1", change(Operation.ADD, DORIS_SQL, validated()));
        Assertions.assertEquals(3, current().currentVersionId());
    }

    @Test
    public void modifyBackToEarlierSqlMakesThatVersionCurrentAgain() {
        // WHY: as in the SDK's own replace, a new version that differs from a kept one only in its id and timestamp
        // makes that kept version current again instead of adding a copy. The version log records the change, and
        // the metadata location changes, which is what the next statement compares; the version id alone does not
        // tell that the view changed.
        createView(sql("spark", SPARK_SQL));
        metadata().alterViewDialect(null, "db1", "v1", change(Operation.ADD, DORIS_SQL, validated()));
        String other = "SELECT customer_id, CAST(0 AS DECIMAL(20, 2)) AS amount FROM orders";
        metadata().alterViewDialect(null, "db1", "v1", change(Operation.MODIFY, other, validated()));
        String location = current().metadataFileLocation();
        metadata().alterViewDialect(null, "db1", "v1", change(Operation.MODIFY, DORIS_SQL, validated()));

        ViewMetadata back = current();
        Assertions.assertEquals(2, back.currentVersionId());
        Assertions.assertEquals(List.of(1, 2, 3),
                back.versions().stream().map(ViewVersion::versionId).sorted().toList());
        Assertions.assertEquals(List.of(1, 2, 3, 2), back.history().stream().map(ViewHistoryEntry::versionId).toList());
        Assertions.assertNotEquals(location, back.metadataFileLocation());
        Assertions.assertEquals(List.of("spark: " + SPARK_SQL, "doris: " + DORIS_SQL), sqlOf(back.currentVersion()));
    }

    @Test
    public void modifyWithTheStoredSqlWritesNothing() {
        createView(sql("doris", DORIS_SQL), sql("spark", SPARK_SQL));
        String location = current().metadataFileLocation();
        metadata().alterViewDialect(null, "db1", "v1", change(Operation.MODIFY, DORIS_SQL, validated()));
        Assertions.assertEquals(location, current().metadataFileLocation());
    }

    @Test
    public void addNeedsNoDorisSqlAndModifyNeedsSome() {
        // fe-core checks this against its own read first; the connector checks the version it writes from.
        createView(sql("spark", SPARK_SQL));
        DorisConnectorException missing = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata().alterViewDialect(null, "db1", "v1", change(Operation.MODIFY, DORIS_SQL, validated())));
        Assertions.assertEquals("View db1.v1 has no SQL for dialect 'doris'", missing.getMessage());

        commitAs("spark", sql("spark", SPARK_SQL), sql("Doris", "SELECT 1"));
        String location = current().metadataFileLocation();
        DorisConnectorException stored = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata().alterViewDialect(null, "db1", "v1", change(Operation.ADD, DORIS_SQL, validated())));
        Assertions.assertEquals("View db1.v1 already has SQL for dialect 'Doris'", stored.getMessage());
        Assertions.assertEquals(location, current().metadataFileLocation());
    }

    @Test
    public void versionCommittedAfterTheValidationIsNeverOverwritten() {
        // WHY: Spark changing the view's logic under the same schema must not be overwritten by Doris SQL that was
        // validated against the old logic, and must not be silently rebased onto either. MUTATION: drop the version
        // check, or reload and rebuild on the new version (what View.replaceVersion() does) -> red.
        createView(sql("spark", SPARK_SQL));
        ConnectorViewMetadata.Version validated = validated();
        ViewMetadata spark = commitAs("spark",
                sql("spark", "SELECT customer_id, SUM(amount) AS amount FROM orders WHERE amount > 0 "
                        + "GROUP BY customer_id"));

        DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata().alterViewDialect(null, "db1", "v1", change(Operation.ADD, DORIS_SQL, validated)));
        // The message names versions, not the metadata locations: the SPI keeps a revision out of what users read.
        Assertions.assertEquals("View db1.v1 changed after the query was validated against its version 1: it is now at "
                + "version 2. Run the statement again", e.getMessage());
        Assertions.assertEquals(spark.metadataFileLocation(), current().metadataFileLocation());
    }

    @Test
    public void rollbackToTheValidatedVersionIdStillNeedsANewValidation() {
        // The version id is the same again, but the view went through another version in between: the metadata
        // location, not the version id, says whether it is the version that was validated.
        createView(sql("spark", SPARK_SQL));
        commitAs("spark", sql("spark", SPARK_SQL));
        ConnectorViewMetadata.Version validated = validated();
        commitAs("spark", sql("spark", "SELECT customer_id, 0 AS amount FROM orders"));
        ViewOperations operations = operations();
        ViewMetadata base = operations.current();
        operations.commit(base, ViewMetadata.buildFrom(base).setCurrentVersionId(2).build());
        ViewMetadata rolledBack = current();
        Assertions.assertEquals(validated.versionId(), rolledBack.currentVersionId());

        DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata().alterViewDialect(null, "db1", "v1", change(Operation.ADD, DORIS_SQL, validated)));
        Assertions.assertEquals("View db1.v1 changed after the query was validated against its version 2: another "
                + "commit replaced its metadata, which is also at version 2. Run the statement again", e.getMessage());
        Assertions.assertEquals(rolledBack.metadataFileLocation(), current().metadataFileLocation());
    }

    @Test
    public void viewDroppedOrCreatedAgainIsNotWritten() {
        createView(sql("spark", SPARK_SQL), sql("trino", TRINO_SQL));
        ConnectorViewMetadata.Version validated = validated();
        catalog.dropView(VIEW);
        DorisConnectorException dropped = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata().alterViewDialect(null, "db1", "v1", change(Operation.ADD, DORIS_SQL, validated)));
        Assertions.assertEquals("View db1.v1 changed after the query was validated: it is no longer an Iceberg view. "
                + "Run the statement again", dropped.getMessage());

        createView(sql("spark", SPARK_SQL), sql("trino", TRINO_SQL));
        DorisConnectorException recreated = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata().alterViewDialect(null, "db1", "v1", change(Operation.ADD, DORIS_SQL, validated)));
        Assertions.assertEquals("View db1.v1 changed after the query was validated against its version 1: it is now at "
                + "version 1 of a view that was created again. Run the statement again", recreated.getMessage());
        Assertions.assertEquals(List.of("spark: " + SPARK_SQL, "trino: " + TRINO_SQL),
                sqlOf(current().currentVersion()));
    }

    @Test
    public void commitThatLosesTheRaceIsRejectedAndNotRetried() {
        // WHY: two writers validated the same version, and the other one commits between this one's load and its
        // commit (another FE, or Spark). The catalog's compare-and-swap rejects this commit; the writer must report
        // it and stop, not reload and commit again. MUTATION: retry on CommitFailedException -> the Doris SQL lands
        // on Spark's new version, commits == 2 -> red.
        createView(sql("spark", SPARK_SQL));
        ConnectorViewMetadata.Version validated = validated();
        ViewOperations loaded = operations();
        AtomicInteger commits = new AtomicInteger();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.view = new BaseView(new ViewOperations() {
            @Override
            public ViewMetadata current() {
                return loaded.current();
            }

            @Override
            public ViewMetadata refresh() {
                return loaded.refresh();
            }

            @Override
            public void commit(ViewMetadata base, ViewMetadata updated) {
                commits.incrementAndGet();
                commitAs("spark", sql("spark", "SELECT customer_id, 1 AS amount FROM orders"));
                loaded.commit(base, updated);
            }
        }, "spark_cat.db1.v1");

        DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata(ops, HMS_DIALECT).alterViewDialect(null, "db1", "v1",
                        change(Operation.ADD, DORIS_SQL, validated)));
        // The message says what this statement did; the view itself moved on to Spark's version, checked below.
        Assertions.assertTrue(e.getMessage().startsWith("Iceberg did not commit the new version of view db1.v1, "
                + "so this statement changed nothing: Cannot commit to view db1.v1 metadata location from "),
                e.getMessage());
        Assertions.assertTrue(e.getMessage().endsWith(". Run the statement again"), e.getMessage());
        Assertions.assertEquals(1, commits.get());
        Assertions.assertEquals(List.of("spark: SELECT customer_id, 1 AS amount FROM orders"),
                sqlOf(current().currentVersion()));
    }

    @Test
    public void commitWithAnUnknownOutcomeIsReportedAsSuch() {
        createView(sql("spark", SPARK_SQL));
        ConnectorViewMetadata.Version validated = validated();
        ViewOperations loaded = operations();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.view = new BaseView(new ViewOperations() {
            @Override
            public ViewMetadata current() {
                return loaded.current();
            }

            @Override
            public ViewMetadata refresh() {
                return loaded.refresh();
            }

            @Override
            public void commit(ViewMetadata base, ViewMetadata updated) {
                throw new CommitStateUnknownException(new RuntimeException("Metastore timed out"));
            }
        }, "spark_cat.db1.v1");

        DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata(ops, HMS_DIALECT).alterViewDialect(null, "db1", "v1",
                        change(Operation.ADD, DORIS_SQL, validated)));
        Assertions.assertTrue(e.getMessage().startsWith("Cannot tell whether the new version of view db1.v1 was "
                + "committed: Metastore timed out"), e.getMessage());
        Assertions.assertTrue(e.getMessage().endsWith("Check its current version with SHOW VIEW DIALECTS before "
                + "running the statement again"), e.getMessage());
    }

    @Test
    public void catalogWithoutTheMetastoreLockIsRefusedBeforeItLoadsTheView() {
        // WHY: without Iceberg's metastore lock a Hive 3 metastore does not compare the metadata location, and when a
        // metastore that compares it refuses a client's retry of an update it already applied, Iceberg 1.12.0's view
        // commit deletes the metadata that update made current. The connector refuses such a catalog before it loads
        // or commits anything. MUTATION: drop the lock check -> the view is loaded and moves to version 2 -> red.
        createView(sql("spark", SPARK_SQL));
        ConnectorViewMetadata.Version validated = validated();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.view = catalog.loadView(VIEW);
        ops.hmsLockEnabled = false;

        DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata(ops, HMS_DIALECT).alterViewDialect(null, "db1", "v1",
                        change(Operation.ADD, DORIS_SQL, validated)));
        Assertions.assertEquals("ALTER VIEW ... DIALECT on db1.v1 requires Iceberg's metastore lock, which the "
                + "catalog's Hive configuration disables with iceberg.engine.hive.lock-enabled=false", e.getMessage());
        Assertions.assertEquals(List.of(), ops.log);
        Assertions.assertEquals(1, current().currentVersionId());
        Assertions.assertEquals(List.of("spark: " + SPARK_SQL), sqlOf(current().currentVersion()));
    }

    @Test
    public void onlyHmsCatalogsInDialectModeWriteViews() {
        // WHY: an Iceberg REST commit asserts only the view's UUID, which every version shares, so it cannot protect
        // a version committed meanwhile; fe-core gates on the capability, and the connector refuses on its own too.
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        for (Map<String, String> properties : List.of(
                Map.of("iceberg.catalog.type", "rest", "iceberg.view.dialect-mode", "true"),
                Map.of("iceberg.catalog.type", "hms"))) {
            DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata(ops, properties).alterViewDialect(null, "db1", "v1", change(Operation.ADD,
                            DORIS_SQL, new ConnectorViewMetadata.Version("u", 1, 0, "loc", Map.of()))));
            Assertions.assertEquals("ALTER VIEW ... DIALECT on db1.v1 requires an Iceberg catalog with "
                    + "iceberg.catalog.type=hms and iceberg.view.dialect-mode=true", e.getMessage());
        }
        Assertions.assertEquals(List.of(), ops.log);
    }
}
