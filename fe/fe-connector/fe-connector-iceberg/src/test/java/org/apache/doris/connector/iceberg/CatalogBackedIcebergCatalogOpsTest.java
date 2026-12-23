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

import org.apache.doris.connector.iceberg.IcebergCatalogOps.CatalogBackedIcebergCatalogOps;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.ServiceFailureException;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.view.View;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Parity tests for the listing internals of {@link CatalogBackedIcebergCatalogOps} (P6-T09): nested
 * namespace recursion, view filtering, and dotted-namespace / external-catalog-name construction —
 * mirroring legacy {@code IcebergMetadataOps}. Drives the real seam against the fail-loud
 * {@link FakeIcebergCatalog} hierarchy (no Mockito), asserting the EXACT names returned AND the exact
 * namespaces the seam constructed.
 */
public class CatalogBackedIcebergCatalogOpsTest {

    private static IcebergCatalogOps ops(Catalog catalog, boolean restFlavor, boolean nestedNamespaceEnabled,
            boolean viewEnabled, Optional<String> externalCatalogName) {
        return new CatalogBackedIcebergCatalogOps(
                catalog, restFlavor, nestedNamespaceEnabled, viewEnabled, externalCatalogName);
    }

    private static IcebergCatalogOps dottedRestOps(Catalog catalog, boolean nested, String root) {
        return new CatalogBackedIcebergCatalogOps(catalog, null, true, nested, true, Optional.of(root),
                RestListQueryCatalog.DOTTED_SEPARATOR, true, table -> () -> { });
    }

    // ---------------------------------------------------------------------
    // listDatabaseNames — nested-namespace recursion (G3)
    // ---------------------------------------------------------------------

    @Test
    public void listDatabaseNamesReturnsLastLevelWhenNotNested() {
        // WHY: in the default (non-nested) mode legacy maps each listed namespace to its LAST level
        // (n.level(n.length()-1)). A nested namespace [a,b] surfaces only as "b". MUTATION: emitting the
        // full dotted name, or recursing when nested is off -> red.
        FakeIcebergCatalog catalog = new FakeIcebergCatalog();
        catalog.childNamespaces.put(Namespace.empty(),
                Arrays.asList(Namespace.of("db_a"), Namespace.of("a", "b")));

        List<String> result = ops(catalog, false, false, true, Optional.empty()).listDatabaseNames();

        Assertions.assertEquals(Arrays.asList("db_a", "b"), result,
                "non-nested mode must return each namespace's last level only");
    }

    @Test
    public void listDatabaseNamesRecursesDottedWhenRestAndNestedEnabled() {
        // WHY: legacy recurses ONLY for a REST catalog with iceberg.rest.nested-namespace-enabled=true,
        // emitting each child's dotted toString() then flat-mapping its descendants. Root -> [a]; a ->
        // [a.b]; a.b -> []. Result must be ["a", "a.b"] in that order. MUTATION: last-level-only, or
        // wrong recursion order -> red.
        FakeIcebergCatalog catalog = new FakeIcebergCatalog();
        catalog.childNamespaces.put(Namespace.empty(), Collections.singletonList(Namespace.of("a")));
        catalog.childNamespaces.put(Namespace.of("a"), Collections.singletonList(Namespace.of("a", "b")));
        catalog.childNamespaces.put(Namespace.of("a", "b"), Collections.emptyList());

        List<String> result = ops(catalog, true, true, true, Optional.empty()).listDatabaseNames();

        Assertions.assertEquals(Arrays.asList("a", "a.b"), result,
                "REST + nested-enabled must recurse and emit dotted namespace names depth-first");
    }

    @Test
    public void listDatabaseNamesSkipsNamespacesDeletedDuringTraversal() {
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
        Namespace deleted = Namespace.of("deleted");
        Namespace parent = Namespace.of("parent");
        Namespace deletedChild = Namespace.of("parent", "deleted");
        Namespace emptyChild = Namespace.of("parent", "empty");
        Namespace sibling = Namespace.of("sibling");
        catalog.childNamespaces.put(Namespace.empty(), Arrays.asList(deleted, parent, sibling));
        catalog.childNamespaces.put(parent, Arrays.asList(deletedChild, emptyChild));
        // The parent listing still contains namespaces that a concurrent DROP has already removed.
        catalog.failures.put(deleted, new NoSuchNamespaceException("Namespace does not exist: %s", deleted));
        catalog.failures.put(deletedChild, new NoSuchNamespaceException("Namespace does not exist: %s", deletedChild));

        List<String> result = ops(catalog, true, true, true, Optional.empty()).listDatabaseNames();

        Assertions.assertEquals(Arrays.asList("parent", "parent.empty", "sibling"), result);
    }

    @Test
    public void listDatabaseNamesSkipsDeletedDottedChildWithoutHidingLiveSplitName() {
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
        Namespace root = Namespace.of("root");
        Namespace deleted = Namespace.of("root", "a.b");
        Namespace parent = Namespace.of("root", "a");
        Namespace sibling = Namespace.of("root", "live");
        catalog.childNamespaces.put(root, Arrays.asList(deleted, parent, sibling));
        catalog.childNamespaces.put(parent, Collections.singletonList(Namespace.of("root", "a", "b")));
        catalog.failures.put(deleted, new NoSuchNamespaceException("Namespace does not exist: %s", deleted));

        List<String> result = ops(catalog, true, true, true, Optional.of("root")).listDatabaseNames();

        Assertions.assertEquals(Arrays.asList("root.a", "root.a.b", "root.live"), result);
    }

    @Test
    public void listDatabaseNamesPropagatesMissingRootNamespace() {
        for (Optional<String> externalCatalogName : Arrays.asList(Optional.<String>empty(), Optional.of("cat"))) {
            FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
            Namespace root = externalCatalogName.map(Namespace::of).orElse(Namespace.empty());
            NoSuchNamespaceException failure = new NoSuchNamespaceException("Missing root: %s", root);
            catalog.failures.put(root, failure);

            Assertions.assertSame(failure, Assertions.assertThrows(NoSuchNamespaceException.class,
                    () -> ops(catalog, true, true, true, externalCatalogName).listDatabaseNames()));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void listDatabaseNamesPropagatesOtherTraversalFailures(boolean rooted) {
        Optional<String> externalCatalogName = rooted ? Optional.of("root") : Optional.empty();
        Namespace root = externalCatalogName.map(Namespace::of).orElseGet(Namespace::empty);
        Namespace child = rooted ? Namespace.of("root", "a.b") : Namespace.of("child");
        for (RuntimeException failure : Arrays.asList(
                new ForbiddenException("Access denied"), new ServiceFailureException("Service unavailable"))) {
            FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
            catalog.childNamespaces.put(root, Collections.singletonList(child));
            catalog.failures.put(child, failure);

            Assertions.assertSame(failure, Assertions.assertThrows(failure.getClass(),
                    () -> ops(catalog, true, true, true, externalCatalogName).listDatabaseNames()));
        }
    }

    @Test
    public void listDatabaseNamesDoesNotRecurseWhenNestedFlagButNotRest() {
        // WHY: legacy gates recursion on `dorisCatalog instanceof IcebergRestExternalCatalog` AS WELL AS
        // the flag, so a non-REST flavor with the nested flag set must STILL fall back to last-level.
        // MUTATION: recursing on the flag alone (ignoring the REST gate) -> red.
        FakeIcebergCatalog catalog = new FakeIcebergCatalog();
        catalog.childNamespaces.put(Namespace.empty(), Collections.singletonList(Namespace.of("a", "b")));

        List<String> result = ops(catalog, false, true, true, Optional.empty()).listDatabaseNames();

        Assertions.assertEquals(Collections.singletonList("b"), result,
                "nested flag without REST flavor must not recurse");
    }

    @Test
    public void listDatabaseNamesUsesExternalCatalogNameAsRoot() {
        // WHY: legacy roots the listing at Namespace.of(externalCatalogName) when present (3-level REST
        // catalogs), else Namespace.empty(). MUTATION: always rooting at Namespace.empty() -> the seam
        // lists the wrong parent -> empty result -> red.
        FakeIcebergCatalog catalog = new FakeIcebergCatalog();
        catalog.childNamespaces.put(Namespace.of("cat"),
                Collections.singletonList(Namespace.of("cat", "db1")));

        List<String> result = ops(catalog, false, false, true, Optional.of("cat")).listDatabaseNames();

        Assertions.assertEquals(Collections.singletonList("db1"), result,
                "external-catalog-name must root the namespace listing");
        Assertions.assertTrue(catalog.log.contains("listNamespaces:cat"),
                "listing must start from the external-catalog-name namespace");
    }

    @Test
    public void listDatabaseNamesEmptyWhenCatalogHasNoNamespaceSupport() {
        // WHY: the guard for a catalog without SupportsNamespaces must be preserved — return empty, never
        // throw. MUTATION: dropping the instanceof guard -> ClassCastException -> red (error).
        List<String> result =
                ops(new PlainIcebergCatalog(), false, false, true, Optional.empty()).listDatabaseNames();

        Assertions.assertTrue(result.isEmpty(),
                "a catalog without namespace support must yield an empty database list");
    }

    // ---------------------------------------------------------------------
    // listTableNames — view filtering (G4)
    // ---------------------------------------------------------------------

    @Test
    public void listTableNamesFiltersOutViewsWhenViewCatalogEnabled() {
        // WHY: iceberg's listTables returns views too, so legacy subtracts the names returned by
        // listViews when the catalog is a (view-enabled) ViewCatalog. MUTATION: not filtering, or
        // filtering the wrong set -> red.
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        catalog.tablesByNs.put(Namespace.of("db1"), Arrays.asList("t1", "v1", "t2"));
        catalog.viewsByNs.put(Namespace.of("db1"), Collections.singletonList("v1"));

        List<String> result = ops(catalog, true, false, true, Optional.empty()).listTableNames("db1");

        Assertions.assertEquals(Arrays.asList("t1", "t2"), result,
                "view names returned by listTables must be filtered out");
    }

    @Test
    public void listTableNamesDoesNotFilterWhenNotViewCatalog() {
        // WHY: a plain Catalog (not a ViewCatalog) cannot list views, so legacy returns the table list
        // unfiltered. MUTATION: attempting to cast to ViewCatalog / filtering anyway -> red.
        FakeIcebergCatalog catalog = new FakeIcebergCatalog();
        catalog.tablesByNs.put(Namespace.of("db1"), Arrays.asList("t1", "v1"));

        List<String> result = ops(catalog, true, false, true, Optional.empty()).listTableNames("db1");

        Assertions.assertEquals(Arrays.asList("t1", "v1"), result,
                "a non-ViewCatalog must return the table list unfiltered");
    }

    @Test
    public void listTableNamesDoesNotFilterWhenRestViewDisabled() {
        // WHY: even a ViewCatalog must skip view filtering when iceberg.rest.view-enabled=false on a REST
        // catalog (isViewCatalogEnabled() returns false), and listViews must NOT be called at all.
        // MUTATION: ignoring the view-enabled flag, or calling listViews regardless -> red.
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        catalog.tablesByNs.put(Namespace.of("db1"), Arrays.asList("t1", "v1"));
        catalog.viewsByNs.put(Namespace.of("db1"), Collections.singletonList("v1"));

        List<String> result = ops(catalog, true, false, false, Optional.empty()).listTableNames("db1");

        Assertions.assertEquals(Arrays.asList("t1", "v1"), result,
                "REST view-disabled must return the table list unfiltered");
        Assertions.assertFalse(catalog.log.contains("listViews:db1"),
                "listViews must not be called when view filtering is disabled");
    }

    @Test
    public void relationListingLoadsEachRemoteListOnceAndDeduplicatesViews() {
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        catalog.tablesByNs.put(Namespace.of("db1"), Arrays.asList("t1", "v1", "t2"));
        catalog.viewsByNs.put(Namespace.of("db1"), Arrays.asList("v1", "v2"));
        IcebergCatalogOps ops = ops(catalog, true, false, true, Optional.empty());
        Assertions.assertEquals(Arrays.asList("t1", "v1", "t2", "v2"), ops.listRelationNames("db1"));
        Assertions.assertEquals(1, Collections.frequency(catalog.log, "listTables:db1"));
        Assertions.assertEquals(1, Collections.frequency(catalog.log, "listViews:db1"));
        catalog.viewsByNs.put(Namespace.of("db1"), Collections.singletonList("v3"));
        Assertions.assertEquals(Arrays.asList("t1", "v1", "t2", "v3"), ops.listRelationNames("db1"),
                "the combined listing must not introduce a long-lived view-name cache");
    }

    @Test
    public void relationListingDoesNotAccessDisabledRestViews() {
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        catalog.tablesByNs.put(Namespace.of("db1"), Arrays.asList("t1", "v1"));
        IcebergCatalogOps ops = ops(catalog, true, false, false, Optional.empty());
        Assertions.assertEquals(Arrays.asList("t1", "v1"), ops.listRelationNames("db1"));
        Assertions.assertFalse(catalog.log.contains("listViews:db1"));
    }

    // ---------------------------------------------------------------------
    // listViewNames / viewExists — the inverse of listTableNames' view subtraction (B0 view SPI)
    // ---------------------------------------------------------------------

    @Test
    public void listViewNamesReturnsViewsWhenViewCatalogEnabled() {
        // WHY: the catalog re-merges these into SHOW TABLES (listTableNames subtracts them). The real impl
        // must surface the ViewCatalog's listViews names. MUTATION: returning empty / not casting to
        // ViewCatalog -> views vanish from SHOW TABLES -> red.
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        catalog.viewsByNs.put(Namespace.of("db1"), Arrays.asList("v1", "v2"));

        List<String> result = ops(catalog, true, false, true, Optional.empty()).listViewNames("db1");

        Assertions.assertEquals(Arrays.asList("v1", "v2"), result);
    }

    @Test
    public void listViewNamesEmptyWhenNotViewCatalog() {
        // WHY: a plain Catalog (not a ViewCatalog) has no views. MUTATION: dropping the isViewCatalogEnabled
        // gate -> a ClassCastException on the non-ViewCatalog -> red.
        FakeIcebergCatalog catalog = new FakeIcebergCatalog();

        List<String> result = ops(catalog, true, false, true, Optional.empty()).listViewNames("db1");

        Assertions.assertTrue(result.isEmpty(), "a non-ViewCatalog must report no views");
    }

    @Test
    public void listViewNamesEmptyWhenRestViewDisabled() {
        // WHY: even a ViewCatalog reports no views when iceberg.rest.view-enabled=false, and listViews must
        // NOT be called. MUTATION: ignoring the view-enabled flag -> listViews called / views surface -> red.
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        catalog.viewsByNs.put(Namespace.of("db1"), Collections.singletonList("v1"));

        List<String> result = ops(catalog, true, false, false, Optional.empty()).listViewNames("db1");

        Assertions.assertTrue(result.isEmpty(), "REST view-disabled must report no views");
        Assertions.assertFalse(catalog.log.contains("listViews:db1"),
                "listViews must not be called when view filtering is disabled");
    }

    @Test
    public void viewExistsTrueOnlyForKnownViewWhenViewCatalogEnabled() {
        // WHY: PluginDrivenExternalTable.isView() resolves from this; it must report true exactly for a view
        // name. MUTATION: hard-coding true/false, or checking the wrong name -> red on one of the two cases.
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        catalog.viewsByNs.put(Namespace.of("db1"), Collections.singletonList("v1"));

        Assertions.assertTrue(ops(catalog, true, false, true, Optional.empty()).viewExists("db1", "v1"));
        Assertions.assertFalse(ops(catalog, true, false, true, Optional.empty()).viewExists("db1", "t1"),
                "a non-view name must not report as a view");
    }

    @Test
    public void viewExistsFalseWhenNotViewCatalogOrRestDisabled() {
        // WHY: the isViewCatalogEnabled gate must short-circuit viewExists to false for a plain Catalog and
        // for a view-disabled REST catalog (never casting / calling viewExists on them). MUTATION: dropping
        // the gate -> ClassCastException on the plain catalog, or a true on the disabled one -> red.
        FakeIcebergCatalog plain = new FakeIcebergCatalog();
        Assertions.assertFalse(ops(plain, true, false, true, Optional.empty()).viewExists("db1", "v1"),
                "a non-ViewCatalog reports no views");

        FakeIcebergViewCatalog disabled = new FakeIcebergViewCatalog();
        disabled.viewsByNs.put(Namespace.of("db1"), Collections.singletonList("v1"));
        Assertions.assertFalse(ops(disabled, true, false, false, Optional.empty()).viewExists("db1", "v1"),
                "REST view-disabled gates viewExists to false");
    }

    // ---------------------------------------------------------------------
    // loadView — SDK-only delegation: returns the iceberg View, gated like the other view ops.
    // (Post-H8 the sql/dialect/column extraction moved up to IcebergConnectorMetadata, which holds the
    //  type-mapping flags; the negative extraction cases now live in IcebergConnectorMetadataTest.)
    // ---------------------------------------------------------------------

    @Test
    public void loadViewReturnsSdkViewByIdentifier() {
        // WHY (post-H8): the seam is SDK-only — loadView returns the catalog's iceberg View for the (db, view)
        // identifier, mirroring loadTable. The sql/dialect/column extraction lives in
        // IcebergConnectorMetadata.getViewDefinition (which holds the type-mapping flags this SDK-only seam does
        // not). MUTATION: returning a different/null view, or building from the wrong identifier -> red.
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        FakeIcebergViewCatalog.StubView view = new FakeIcebergViewCatalog.StubView(null);
        catalog.loadableViews.put(TableIdentifier.of(Namespace.of("db1"), "v1"), view);

        View loaded = ops(catalog, true, false, true, Optional.empty()).loadView("db1", "v1");

        Assertions.assertSame(view, loaded, "the seam must return the catalog's SDK View unchanged");
        Assertions.assertTrue(catalog.log.contains("loadView:db1.v1"),
                "the seam must load the view by its (db, view) identifier");
    }

    @Test
    public void loadViewThrowsWhenNotViewCatalog() {
        // WHY: a plain Catalog has no views; loadView must fail loud (gate before any cast).
        // MUTATION: dropping the isViewCatalogEnabled gate -> ClassCastException instead of the clear error.
        FakeIcebergCatalog plain = new FakeIcebergCatalog();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops(plain, true, false, true, Optional.empty()).loadView("db1", "v1"));
    }

    @Test
    public void loadViewThrowsWhenRestViewDisabled() {
        // WHY: even a ViewCatalog reports no views when iceberg.rest.view-enabled=false; loadView must NOT be
        // called. MUTATION: ignoring the view-enabled flag -> loadView reached -> the gate's purpose is lost.
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        catalog.loadableViews.put(TableIdentifier.of(Namespace.of("db1"), "v1"),
                new FakeIcebergViewCatalog.StubView(null));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops(catalog, true, false, false, Optional.empty()).loadView("db1", "v1"));
        Assertions.assertFalse(catalog.log.contains("loadView:db1.v1"),
                "loadView must not be called when view support is disabled");
    }

    // ---------------------------------------------------------------------
    // dropView — delegate to ViewCatalog.dropView, gated like the other view ops (B2 DROP)
    // ---------------------------------------------------------------------

    @Test
    public void dropViewDelegatesToViewCatalogByIdentifier() {
        // WHY: DROP VIEW on a flipped iceberg view must reach ViewCatalog.dropView with the (db, view)
        // identifier. MUTATION: dropping the delegation / passing the wrong identifier -> the view survives ->
        // the viewExists assertion below goes red.
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        catalog.viewsByNs.put(Namespace.of("db1"), new ArrayList<>(Arrays.asList("v1", "v2")));

        ops(catalog, true, false, true, Optional.empty()).dropView("db1", "v1");

        Assertions.assertTrue(catalog.log.contains("dropView:db1.v1"),
                "the seam must drop the view by its (db, view) identifier");
        Assertions.assertFalse(catalog.viewExists(TableIdentifier.of(Namespace.of("db1"), "v1")),
                "the dropped view must no longer exist");
        Assertions.assertTrue(catalog.viewExists(TableIdentifier.of(Namespace.of("db1"), "v2")),
                "only the named view is dropped");
    }

    @Test
    public void dropViewThrowsWhenNotViewCatalog() {
        // WHY: a plain Catalog has no views; dropView must fail loud (gate before any cast), mirroring legacy
        // performDropView. MUTATION: dropping the isViewCatalogEnabled gate -> ClassCastException on the plain
        // catalog instead of the clear error.
        FakeIcebergCatalog plain = new FakeIcebergCatalog();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops(plain, true, false, true, Optional.empty()).dropView("db1", "v1"));
    }

    @Test
    public void dropViewThrowsWhenRestViewDisabled() {
        // WHY: even a ViewCatalog reports no views when iceberg.rest.view-enabled=false; dropView must NOT be
        // called. MUTATION: ignoring the view-enabled flag -> dropView reached -> the gate's purpose is lost.
        FakeIcebergViewCatalog catalog = new FakeIcebergViewCatalog();
        catalog.viewsByNs.put(Namespace.of("db1"), new ArrayList<>(Collections.singletonList("v1")));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops(catalog, true, false, false, Optional.empty()).dropView("db1", "v1"));
        Assertions.assertFalse(catalog.log.contains("dropView:db1.v1"),
                "dropView must not be called when view support is disabled");
    }

    // ---------------------------------------------------------------------
    // namespace construction — rooted direct children and unrooted dotted names
    // ---------------------------------------------------------------------

    @Test
    public void listTableNamesKeepsRootedDirectChildInOneLevel() {
        FakeIcebergCatalog catalog = new FakeIcebergCatalog();

        ops(catalog, false, false, true, Optional.of("cat")).listTableNames("a.b");

        Assertions.assertEquals(Namespace.of("cat", "a.b"), catalog.lastListTablesNs,
                "a rooted direct child must resolve to the namespace returned by discovery");
    }

    @Test
    public void rootedViewOperationsUseTheDiscoveredNamespaceWithEitherViewFacet() {
        for (boolean nested : Arrays.asList(false, true)) {
            for (boolean separateViewFacet : Arrays.asList(false, true)) {
                FakeIcebergViewCatalog views = new FakeIcebergViewCatalog();
                FakeIcebergCatalog catalog = separateViewFacet ? new FakeIcebergCatalog() : views;
                Namespace ns = Namespace.of("root", "db");
                catalog.childNamespaces.put(Namespace.of("root"), Collections.singletonList(ns));
                views.viewsByNs.put(ns, new ArrayList<>(Collections.singletonList("v")));
                FakeIcebergViewCatalog.StubView view = new FakeIcebergViewCatalog.StubView(null);
                views.loadableViews.put(TableIdentifier.of(ns, "v"), view);
                CatalogBackedIcebergCatalogOps ops = new CatalogBackedIcebergCatalogOps(catalog,
                        separateViewFacet ? views : null, true, nested, true, Optional.of("root"));
                String db = nested ? "root.db" : "db";
                Assertions.assertEquals(Collections.singletonList(db), ops.listDatabaseNames());
                Assertions.assertEquals(Collections.singletonList("v"), ops.listViewNames(db));
                Assertions.assertTrue(ops.viewExists(db, "v"));
                Assertions.assertSame(view, ops.loadView(db, "v"));
                ops.dropView(db, "v");
                Assertions.assertFalse(ops.viewExists(db, "v"));
            }
        }
    }

    @Test
    public void listTableNamesTrimsUnicodeWhitespaceLikeGuava() {
        // WHY: legacy getNamespace splits via Guava Splitter.trimResults(), whose trimming is
        // CharMatcher.whitespace() -- it strips the Unicode whitespace chars above U+0020 (e.g. the
        // ideographic space U+3000), which plain String.trim() (only <= U+0020) does NOT. A db name
        // with U+3000 edges must therefore trim to the same namespace legacy produces. MUTATION: plain
        // String.trim() leaves the U+3000 -> a different Iceberg namespace -> red. (NBSP U+00A0 is
        // intentionally avoided: Guava whitespace() excludes it, so it is not a divergence.)
        FakeIcebergCatalog catalog = new FakeIcebergCatalog();

        ops(catalog, false, false, true, Optional.empty()).listTableNames("\u3000db1\u3000");

        Assertions.assertEquals(Namespace.of("db1"), catalog.lastListTablesNs,
                "U+3000 whitespace edges must be trimmed, matching legacy Guava trimResults()");
    }

    @Test
    public void databaseExistsSplitsDottedNamespace() {
        // WHY: databaseExists must check the SPLIT multi-level namespace, not the dotted string as a
        // single level. MUTATION: Namespace.of("a.b") (one level) -> miss -> red.
        FakeIcebergCatalog catalog = new FakeIcebergCatalog();
        catalog.existingNamespaces.add(Namespace.of("a", "b"));

        boolean exists = ops(catalog, false, false, true, Optional.empty()).databaseExists("a.b");

        Assertions.assertTrue(exists, "a dotted db name must resolve to the multi-level namespace");
        Assertions.assertEquals(Namespace.of("a", "b"), catalog.lastNamespaceExistsNs,
                "databaseExists must build the multi-level namespace from the dotted name");
    }

    @Test
    public void databaseExistsFalseWhenNoNamespaceSupport() {
        // WHY: the no-namespace-support guard returns false (never throws). MUTATION: dropping the guard
        // -> ClassCastException -> red.
        boolean exists =
                ops(new PlainIcebergCatalog(), false, false, true, Optional.empty()).databaseExists("db1");

        Assertions.assertFalse(exists, "a catalog without namespace support reports no databases");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void nestedDatabaseOpsRejectExactDottedAlias(boolean canonicalExists) {
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
        catalog.addNamespace(Namespace.of("root", "r"));
        catalog.addNamespace(Namespace.of("root", "r.s"));
        Namespace canonical = Namespace.of("root", "r", "s");
        if (canonicalExists) {
            catalog.addNamespace(canonical);
        }
        IcebergCatalogOps ops = ops(catalog, true, true, true, Optional.of("root"));
        String dbName = canonical.toString();

        Assertions.assertFalse(ops.listDatabaseNames().contains(dbName));
        Assertions.assertFalse(ops.databaseExists(dbName), "IF NOT EXISTS must not reuse an ambiguous name");
        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.createDatabase(dbName, Collections.emptyMap()));
        Assertions.assertTrue(failure.getMessage().contains("'" + dbName + "' is ambiguous"));
        Assertions.assertTrue(catalog.createdNamespaces.isEmpty(), "Ambiguity must fail before the namespace write");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void nestedDatabaseOpsUseExactNamespacePathsWithDottedRestListSeparator(boolean canonicalExists) {
        FailingNamespaceCatalog catalog = new RestListQueryCatalog();
        Namespace literal = Namespace.of("root", "r.s");
        Namespace literalChild = Namespace.of("root", "r.s", "t");
        Namespace exact = Namespace.of("root", "r", "s");
        Namespace deep = Namespace.of("root", "r", "s", "t", "u");
        Namespace healthy = Namespace.of("root", "r", "s", "healthy");
        catalog.addNamespace(Namespace.of("root"));
        catalog.addNamespace(Namespace.of("root", "r"));
        catalog.addNamespace(literal);
        catalog.addNamespace(literalChild);
        catalog.addNamespace(Namespace.of("root", "r.s", "t", "u"));
        if (canonicalExists) {
            catalog.addNamespace(exact);
            catalog.addNamespace(Namespace.of("root", "r", "s", "t"));
            catalog.addNamespace(deep);
            catalog.addNamespace(healthy);
            Assertions.assertFalse(catalog.listNamespaces(literal).contains(literalChild));
        } else {
            // The literal namespace is live, but the query parameter addresses the missing split parent.
            Assertions.assertThrows(NoSuchNamespaceException.class, () -> catalog.listNamespaces(literal));
        }
        Assertions.assertTrue(catalog.namespaceExists(literal));
        IcebergCatalogOps ops = dottedRestOps(catalog, true, "root");

        Assertions.assertEquals(canonicalExists ? Arrays.asList("root.r", healthy.toString())
                : Collections.singletonList("root.r"), ops.listDatabaseNames());
        for (Namespace target : Arrays.asList(exact, deep)) {
            String dbName = target.toString();
            Assertions.assertFalse(ops.databaseExists(dbName));
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> ops.createDatabase(dbName, Collections.emptyMap()));
            Assertions.assertTrue(failure.getMessage().contains("'" + dbName + "' is ambiguous"));
        }
        Assertions.assertTrue(catalog.createdNamespaces.isEmpty());
    }

    @Test
    public void nestedDatabaseOpsRequireEvidenceOfLiteralLevelOnFlatteningBackends() {
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog() {
            @Override
            public boolean namespaceExists(Namespace namespace) {
                return super.namespaceExists(Namespace.of(namespace.toString().split("\\.")));
            }
        };
        Namespace canonical = Namespace.of("root", "r", "s");
        catalog.addNamespace(Namespace.of("root", "r"));
        catalog.addNamespace(canonical);
        // A JDBC-style lookup aliases these arrays but only the split representation is listed.
        Assertions.assertTrue(catalog.namespaceExists(Namespace.of("root", "r.s")));
        IcebergCatalogOps ops = ops(catalog, true, true, true, Optional.of("root"));

        Assertions.assertTrue(ops.databaseExists(canonical.toString()));
    }

    @Test
    public void nestedDatabaseCreateLetsBackendHandleAnAbsentConfiguredRoot() {
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
        Namespace root = Namespace.of("root");
        Namespace target = Namespace.of("root", "r", "s");
        NoSuchNamespaceException missingRoot = new NoSuchNamespaceException("Missing root: %s", root);
        catalog.failures.put(root, missingRoot);
        IcebergCatalogOps ops = ops(catalog, true, true, true, Optional.of("root"));

        Assertions.assertSame(missingRoot, Assertions.assertThrows(NoSuchNamespaceException.class,
                ops::listDatabaseNames));
        ops.createDatabase(target.toString(), Collections.emptyMap());

        Assertions.assertEquals(Collections.singletonList(target), catalog.createdNamespaces);
    }

    @Test
    public void nestedDatabaseOpsAllowUniqueDescendantAndHealthySibling() {
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
        Namespace canonical = Namespace.of("root", "r", "s");
        catalog.addNamespace(Namespace.of("root", "r"));
        catalog.addNamespace(Namespace.of("root", "r.s"));
        catalog.addNamespace(canonical);
        IcebergCatalogOps ops = ops(catalog, true, true, true, Optional.of("root"));
        Assertions.assertFalse(ops.listDatabaseNames().contains(canonical.toString()));

        List<Namespace> createTargets = Arrays.asList(Namespace.of("root", "r", "s", "unique"),
                Namespace.of("root", "r", "healthy"));
        for (Namespace namespace : createTargets) {
            String dbName = namespace.toString();
            Assertions.assertFalse(ops.databaseExists(dbName));

            ops.createDatabase(dbName, Collections.emptyMap());

            Assertions.assertTrue(ops.databaseExists(dbName));
            Assertions.assertTrue(ops.listDatabaseNames().contains(dbName));
        }
        Assertions.assertEquals(createTargets, catalog.createdNamespaces);
    }

    @Test
    public void nestedDatabaseCreateWithoutExactEndpointUsesStructuredLists() {
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
        catalog.exactNamespaceSupported = false;
        Namespace root = Namespace.of("root");
        Namespace literal = Namespace.of("root", "r.s");
        Namespace literalChild = Namespace.of("root", "r.s", "t");
        Namespace canonical = Namespace.of("root", "r", "s");
        for (Namespace namespace : Arrays.asList(root, Namespace.of("root", "r"), canonical, literal, literalChild,
                Namespace.of("root", "r.s", "t", "u.v"), Namespace.of("root", "r.s", "unrelated"))) {
            catalog.addNamespace(namespace);
        }
        catalog.failures.put(Namespace.of("root", "r.s", "unrelated"),
                new ServiceFailureException("Unrelated namespace lookup failed"));
        IcebergCatalogOps ops = ops(catalog, true, true, true, Optional.of("root"));

        Namespace unique = Namespace.of("root", "r", "s", "unique");
        ops.createDatabase(unique.toString(), Collections.emptyMap());

        for (String dbName : Arrays.asList(canonical.toString(), "root.r.s.t.u.v")) {
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> ops.createDatabase(dbName, Collections.emptyMap()));
            Assertions.assertTrue(failure.getMessage().contains("'" + dbName + "' is ambiguous"));
        }
        Assertions.assertEquals(Collections.singletonList(unique), catalog.createdNamespaces);
        Assertions.assertThrows(UnsupportedOperationException.class, () -> ops.databaseExists(unique.toString()));
    }

    @Test
    public void nestedDatabaseCreateWithoutExactEndpointRejectsLossyListChildren() {
        FailingNamespaceCatalog catalog = new RestListQueryCatalog();
        catalog.exactNamespaceSupported = false;
        Namespace literal = Namespace.of("root", "r.s");
        Namespace splitChild = Namespace.of("root", "r", "s", "sibling");
        for (Namespace namespace : Arrays.asList(Namespace.of("root"), Namespace.of("root", "r"),
                Namespace.of("root", "r", "s"), literal, splitChild)) {
            catalog.addNamespace(namespace);
        }
        Assertions.assertEquals(Collections.singletonList(splitChild), catalog.listNamespaces(literal));
        IcebergCatalogOps ops = dottedRestOps(catalog, true, "root");

        Namespace unique = Namespace.of("root", "r", "s", "s");
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.createDatabase(unique.toString(), Collections.emptyMap()));
        Assertions.assertTrue(catalog.createdNamespaces.isEmpty());
    }

    @Test
    public void nestedDatabaseCreateRejectsUnverifiableAliasBehindLossyList() {
        FailingNamespaceCatalog catalog = new RestListQueryCatalog();
        catalog.exactNamespaceSupported = false;
        for (Namespace namespace : Arrays.asList(Namespace.of("root"), Namespace.of("root", "r"),
                Namespace.of("root", "r", "s"), Namespace.of("root", "r.s"), Namespace.of("root", "r.s", "t"))) {
            catalog.addNamespace(namespace);
        }
        IcebergCatalogOps ops = dottedRestOps(catalog, true, "root");

        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.createDatabase("root.r.s.t", Collections.emptyMap()));
        Assertions.assertTrue(catalog.createdNamespaces.isEmpty());
    }

    @Test
    public void nestedDatabaseCreateUsesExactPathsWhenAnIntermediateLevelContainsTheSeparator() {
        String separator = "%2D";
        FailingNamespaceCatalog catalog = new RestListQueryCatalog(separator);
        Namespace parent = Namespace.of("root", "a-b");
        Namespace alias = Namespace.of("root", "a-b", "c.d");
        for (Namespace namespace : Arrays.asList(Namespace.of("root"), parent, alias)) {
            catalog.addNamespace(namespace);
        }
        Assertions.assertThrows(NoSuchNamespaceException.class, () -> catalog.listNamespaces(parent));
        Assertions.assertTrue(catalog.namespaceExists(alias));
        IcebergCatalogOps ops = new CatalogBackedIcebergCatalogOps(catalog, null, true, true, true,
                Optional.of("root"), separator, true, table -> () -> { });

        Assertions.assertEquals(Collections.singletonList("root.a-b"), ops.listDatabaseNames());
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.createDatabase("root.a-b.c.d", Collections.emptyMap()));
        Assertions.assertTrue(catalog.createdNamespaces.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void databaseDiscoveryRejectsRootThatCannotRoundTripThroughRestList(boolean nested) {
        FailingNamespaceCatalog catalog = new RestListQueryCatalog();
        catalog.addNamespace(Namespace.of("r.s"));
        catalog.addNamespace(Namespace.of("r", "s"));
        catalog.addNamespace(Namespace.of("r", "s", "wrong"));
        IcebergCatalogOps ops = dottedRestOps(catalog, nested, "r.s");

        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                ops::listDatabaseNames);
        Assertions.assertTrue(failure.getMessage().contains("cannot address configured root namespace [r.s]"));
    }

    @Test
    public void nestedDatabaseCreateCanUseExactPathsWhenRootListingIsForbidden() {
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
        Namespace root = Namespace.of("root");
        catalog.addNamespace(root);
        catalog.addNamespace(Namespace.of("root", "r"));
        catalog.failures.put(root, new ForbiddenException("Cannot list the configured root"));
        IcebergCatalogOps ops = ops(catalog, true, true, true, Optional.of("root"));

        Namespace unique = Namespace.of("root", "r", "unique");
        ops.createDatabase(unique.toString(), Collections.emptyMap());
        catalog.addNamespace(Namespace.of("root", "r.s"));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.createDatabase("root.r.s", Collections.emptyMap()));
        catalog.exactNamespaceSupported = false;
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> ops.createDatabase("root.r.other", Collections.emptyMap()));
        Assertions.assertEquals(Collections.singletonList(unique), catalog.createdNamespaces);
    }

    @Test
    public void nestedDatabaseCreateWithoutExactEndpointRefreshesDirectAlias() {
        Namespace root = Namespace.of("root");
        Namespace parent = Namespace.of("root", "r");
        Namespace literal = Namespace.of("root", "r.s");
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog() {
            @Override
            public List<Namespace> listNamespaces(Namespace namespace) {
                List<Namespace> children = super.listNamespaces(namespace);
                if (namespace.equals(root)) {
                    childNamespaces.put(root, Collections.singletonList(parent));
                }
                return children;
            }
        };
        catalog.exactNamespaceSupported = false;
        catalog.addNamespace(root);
        catalog.addNamespace(parent);
        catalog.childNamespaces.put(root, Arrays.asList(parent, literal));
        IcebergCatalogOps ops = ops(catalog, true, true, true, Optional.of("root"));

        Namespace canonical = Namespace.of("root", "r", "s");
        ops.createDatabase(canonical.toString(), Collections.emptyMap());

        Assertions.assertEquals(Collections.singletonList(canonical), catalog.createdNamespaces);
    }

    @Test
    public void nestedDatabaseOpsSkipDroppedDottedAliasAndUnrelatedBranches() {
        FailingNamespaceCatalog catalog = new RestListQueryCatalog();
        Namespace root = Namespace.of("root");
        Namespace parent = Namespace.of("root", "r");
        Namespace literal = Namespace.of("root", "r.s");
        Namespace sibling = Namespace.of("root", "unrelated");
        Namespace canonical = Namespace.of("root", "r", "s");
        catalog.addNamespace(root);
        catalog.addNamespace(parent);
        catalog.addNamespace(sibling);
        catalog.childNamespaces.put(root, Arrays.asList(parent, sibling, literal));
        catalog.failures.put(sibling, new ServiceFailureException("Unrelated namespace lookup failed"));
        IcebergCatalogOps ops = ops(catalog, true, true, true, Optional.of("root"));

        ops.createDatabase(canonical.toString(), Collections.emptyMap());

        Assertions.assertEquals(Collections.singletonList(canonical), catalog.createdNamespaces);
        // LIST now reaches the live split path, while the exact path still says the listed alias is gone.
        Assertions.assertTrue(catalog.listNamespaces(literal).isEmpty());
        Assertions.assertFalse(catalog.namespaceExists(literal));
        Assertions.assertTrue(ops.databaseExists(canonical.toString()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void nestedDatabaseOpsPropagateDottedAliasExistenceFailure(boolean suffixProbe) {
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
        Namespace literal = Namespace.of("root", "r.s");
        Namespace canonical = Namespace.of("root", "r", "s");
        catalog.addNamespace(Namespace.of("root", "r"));
        catalog.addNamespace(literal);
        catalog.addNamespace(canonical);
        Namespace db = suffixProbe ? Namespace.of("root", "r", "s", "t") : canonical;
        if (suffixProbe) {
            catalog.addNamespace(db);
        }
        Namespace probe = suffixProbe ? Namespace.of("root", "r.s", "t") : literal;
        IcebergCatalogOps ops = ops(catalog, true, true, true, Optional.of("root"));

        for (RuntimeException failure : Arrays.asList(
                new ForbiddenException("Access denied"), new ServiceFailureException("Metadata service unavailable"))) {
            catalog.existenceFailures.put(probe, failure);
            Assertions.assertSame(failure, Assertions.assertThrows(failure.getClass(),
                    () -> ops.databaseExists(db.toString())));
            Assertions.assertSame(failure, Assertions.assertThrows(failure.getClass(),
                    () -> ops.createDatabase(db.toString(), Collections.emptyMap())));
        }
        Assertions.assertTrue(catalog.createdNamespaces.isEmpty());
    }

    @Test
    public void nestedDatabaseOpsPropagateRelevantParentListingFailure() {
        FailingNamespaceCatalog catalog = new FailingNamespaceCatalog();
        Namespace parent = Namespace.of("root", "r");
        Namespace canonical = Namespace.of("root", "r", "s", "t");
        catalog.addNamespace(parent);
        catalog.addNamespace(canonical);
        ForbiddenException failure = new ForbiddenException("Cannot list the requested parent");
        catalog.failures.put(parent, failure);
        IcebergCatalogOps ops = ops(catalog, true, true, true, Optional.of("root"));

        Assertions.assertSame(failure, Assertions.assertThrows(ForbiddenException.class,
                () -> ops.databaseExists(canonical.toString())));
        Assertions.assertTrue(catalog.createdNamespaces.isEmpty());
    }

    @Test
    public void tableExistsSplitsDottedNamespace() {
        // WHY: tableExists must build TableIdentifier.of(<split namespace>, table). MUTATION: single-level
        // namespace from a dotted db -> wrong identifier -> miss -> red.
        FakeIcebergCatalog catalog = new FakeIcebergCatalog();
        catalog.existingTables.add(TableIdentifier.of(Namespace.of("a", "b"), "t1"));

        boolean exists = ops(catalog, false, false, true, Optional.empty()).tableExists("a.b", "t1");

        Assertions.assertTrue(exists, "a dotted db name must resolve to the multi-level table identifier");
        Assertions.assertEquals(TableIdentifier.of(Namespace.of("a", "b"), "t1"), catalog.lastTableExistsId,
                "tableExists must build the identifier from the split namespace");
    }

    @Test
    public void hmsLockEnabledReadsTheConfigurationOfTheHiveCatalog() {
        // WHY: ALTER VIEW ... DIALECT refuses a catalog whose commits skip Iceberg's metastore lock, so the answer must
        // come from the configuration HiveCatalog gives its view operations, with Iceberg's default (the lock on).
        // MUTATION: a constant true, or a default of false -> red.
        DorisHiveCatalog catalog = new DorisHiveCatalog();
        catalog.setConf(new Configuration(false));
        Assertions.assertTrue(new CatalogBackedIcebergCatalogOps(catalog).hmsLockEnabled());

        Configuration withoutLock = new Configuration(false);
        withoutLock.setBoolean("iceberg.engine.hive.lock-enabled", false);
        catalog.setConf(withoutLock);
        Assertions.assertFalse(new CatalogBackedIcebergCatalogOps(catalog).hmsLockEnabled());
    }

    private static class FailingNamespaceCatalog extends FakeIcebergCatalog {
        private final Map<Namespace, RuntimeException> failures = new HashMap<>();
        private final Map<Namespace, RuntimeException> existenceFailures = new HashMap<>();
        private final List<Namespace> createdNamespaces = new ArrayList<>();
        private boolean exactNamespaceSupported = true;

        @Override
        public List<Namespace> listNamespaces(Namespace ns) {
            RuntimeException failure = failures.get(ns);
            if (failure != null) {
                throw failure;
            }
            return super.listNamespaces(ns);
        }

        @Override
        public boolean namespaceExists(Namespace namespace) {
            RuntimeException failure = existenceFailures.get(namespace);
            if (failure != null) {
                throw failure;
            }
            if (!exactNamespaceSupported) {
                throw new UnsupportedOperationException("Server does not support namespace metadata");
            }
            return super.namespaceExists(namespace);
        }

        @Override
        public void createNamespace(Namespace namespace, Map<String, String> metadata) {
            createdNamespaces.add(namespace);
            addNamespace(namespace);
        }

        private void addNamespace(Namespace namespace) {
            existingNamespaces.add(namespace);
            Namespace parent = Namespace.of(Arrays.copyOf(namespace.levels(), namespace.length() - 1));
            List<Namespace> children = new ArrayList<>(childNamespaces.getOrDefault(parent, Collections.emptyList()));
            children.add(namespace);
            childNamespaces.put(parent, children);
        }
    }

    private static class RestListQueryCatalog extends FailingNamespaceCatalog {
        private static final String DOTTED_SEPARATOR = "%2E";
        private final String separator;

        private RestListQueryCatalog() {
            this(DOTTED_SEPARATOR);
        }

        private RestListQueryCatalog(String separator) {
            this.separator = separator;
        }

        @Override
        public List<Namespace> listNamespaces(Namespace namespace) {
            String query = RESTUtil.namespaceToQueryParam(namespace, separator);
            Namespace parent = RESTUtil.namespaceFromQueryParam(query, separator);
            if (!existingNamespaces.contains(parent)) {
                throw new NoSuchNamespaceException("Missing REST LIST parent: %s", parent);
            }
            return super.listNamespaces(parent);
        }

        @Override
        public boolean namespaceExists(Namespace namespace) {
            String path = RESTUtil.encodeNamespaceAsPathSegment(namespace, separator);
            return super.namespaceExists(RESTUtil.decodeNamespaceAsPathSegment(path, separator));
        }
    }
}
