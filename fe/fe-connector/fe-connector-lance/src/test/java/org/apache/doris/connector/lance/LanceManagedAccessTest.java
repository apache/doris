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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.DescribeTableVersionResponse;
import org.lance.namespace.model.ListTableVersionsRequest;
import org.lance.namespace.model.ListTableVersionsResponse;
import org.lance.namespace.model.TableVersion;

import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/** How a managed table's access, newest version and branch directory are resolved, without JNI. */
class LanceManagedAccessTest {
    private static final String LOCATION = "s3://example-bucket/items.lance";

    /** A table_uri may add a query, such as presigned credentials, to the location; Doris opens it. */
    @Test
    void tableUriMayAddAQueryToTheLocation() {
        LanceTableAccess access = client(describing(LOCATION, LOCATION + "?sig=abc"))
                .resolveTableAccess("default", "items");
        Assertions.assertTrue(access.isManagedVersioning());
        Assertions.assertEquals(LOCATION + "?sig=abc", access.getDatasetUri());
        Assertions.assertEquals(Arrays.asList("items"), access.getNamespaceTableId());

        DorisConnectorException elsewhere = Assertions.assertThrows(DorisConnectorException.class,
                () -> client(describing(LOCATION, "s3://example-bucket/other.lance?sig=abc"))
                        .resolveTableAccess("default", "items"));
        Assertions.assertTrue(elsewhere.getMessage().contains("differs from location"), elsewhere.getMessage());

        // The manifest paths the namespace records are relative to the location, so it must report one.
        DorisConnectorException noLocation = Assertions.assertThrows(DorisConnectorException.class,
                () -> client(describing(null, LOCATION)).resolveTableAccess("default", "items"));
        Assertions.assertTrue(noLocation.getMessage().contains("returned no location for managed table"),
                noLocation.getMessage());
    }

    /**
     * Lance drops a URI fragment, so a branch directory joined after one stays on the table root, and a branch
     * would be read from the main chain. A managed table is refused when the URI it is opened with carries a
     * fragment, even when the location carries the same one; a location that alone carries one differs from the
     * table_uri.
     */
    @Test
    void managedTableUriMustNotCarryAFragment() {
        String fragment = "Lance managed table URI must not contain a fragment: [items]";
        for (FakeLanceNamespace namespace : Arrays.asList(describing(LOCATION + "#meta", LOCATION + "#meta"),
                describing(LOCATION + "#meta", null), describing(LOCATION, LOCATION + "#meta"))) {
            DorisConnectorException refused = Assertions.assertThrows(DorisConnectorException.class,
                    () -> client(namespace).resolveTableAccess("default", "items"));
            Assertions.assertEquals(fragment, refused.getMessage());
        }
        DorisConnectorException differs = Assertions.assertThrows(DorisConnectorException.class,
                () -> client(describing(LOCATION + "#meta", LOCATION)).resolveTableAccess("default", "items"));
        Assertions.assertTrue(differs.getMessage().contains("differs from location"), differs.getMessage());
    }

    /**
     * Managed tables are described on every read, so their describes must not queue behind each other: each
     * describe below waits until the other one has started.
     */
    @Test
    void managedDescribesRunConcurrently() throws Exception {
        CountDownLatch bothStarted = new CountDownLatch(2);
        FakeLanceNamespace namespace = new FakeLanceNamespace();
        namespace.describe = request -> {
            bothStarted.countDown();
            try {
                if (!bothStarted.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("the other describe never started");
                }
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            return new DescribeTableResponse().location(LOCATION).tableUri(LOCATION).managedVersioning(true);
        };
        LanceNamespaceClient client = client(namespace);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<LanceTableAccess> first = executor.submit(() -> client.resolveTableAccess("default", "a"));
            Future<LanceTableAccess> second = executor.submit(() -> client.resolveTableAccess("default", "b"));
            Assertions.assertTrue(first.get(20, TimeUnit.SECONDS).isManagedVersioning());
            Assertions.assertTrue(second.get(20, TimeUnit.SECONDS).isManagedVersioning());
        } finally {
            executor.shutdownNow();
        }
    }

    /** An s3+ddb URI commits through DynamoDB, which would record and finalize versions on read. */
    @Test
    void managedTableRejectsADynamoDbCommitUri() {
        String ddb = "s3+ddb://example-bucket/items.lance";
        DorisConnectorException rejected = Assertions.assertThrows(DorisConnectorException.class,
                () -> client(describing(ddb, ddb + "?ddbTableName=commits")).resolveTableAccess("default", "items"));
        Assertions.assertTrue(rejected.getMessage().contains("s3+ddb"), rejected.getMessage());
    }

    /** A limit is an upper bound: an empty page with a token does not mean an empty history. */
    @Test
    void newestVersionFollowsPageTokens() {
        FakeLanceNamespace namespace = describing(LOCATION, LOCATION);
        namespace.listTableVersions = pages(
                new ListTableVersionsResponse().versions(Collections.emptyList()).pageToken("p2"),
                new ListTableVersionsResponse().versions(Collections.singletonList(
                        new TableVersion().version(3L).manifestPath("items.lance/_versions/3.manifest"))));
        LanceNamespaceClient client = client(namespace);
        LanceTableAccess access = client.resolveTableAccess("default", "items");
        Optional<TableVersion> newest = client.latestManagedVersion(access, Optional.of("dev"));
        Assertions.assertEquals(Long.valueOf(3), newest.map(TableVersion::getVersion).orElse(null));
        List<ListTableVersionsRequest> sent = namespace.versionListings;
        Assertions.assertEquals(2, sent.size());
        Assertions.assertNull(sent.get(0).getPageToken());
        Assertions.assertEquals("p2", sent.get(1).getPageToken());
        Assertions.assertEquals("dev", sent.get(1).getBranch());
        Assertions.assertEquals(Boolean.TRUE, sent.get(1).getDescending());
        Assertions.assertEquals(Integer.valueOf(1), sent.get(1).getLimit());

        // Every page empty: the chain records no version.
        FakeLanceNamespace empty = describing(LOCATION, LOCATION);
        empty.listTableVersions = pages(
                new ListTableVersionsResponse().versions(Collections.emptyList()).pageToken("p2"),
                new ListTableVersionsResponse().versions(Collections.emptyList()));
        LanceNamespaceClient emptyClient = client(empty);
        Assertions.assertEquals(Optional.empty(), emptyClient.latestManagedVersion(
                emptyClient.resolveTableAccess("default", "items"), Optional.empty()));

        // A token the namespace hands out twice would loop forever.
        FakeLanceNamespace looping = describing(LOCATION, LOCATION);
        looping.listTableVersions = request -> new ListTableVersionsResponse().versions(Collections.emptyList())
                .pageToken("p2");
        LanceNamespaceClient loopingClient = client(looping);
        LanceTableAccess loopingAccess = loopingClient.resolveTableAccess("default", "items");
        Assertions.assertEquals("Lance namespace repeated a pagination token", Assertions.assertThrows(
                DorisConnectorException.class, () -> loopingClient.latestManagedVersion(loopingAccess,
                        Optional.empty())).getMessage());
    }

    /** The whole history is listed, without a page size, and a version describe must answer that version. */
    @Test
    void historyIsListedWholeAndDescribesAnswerTheirVersion() {
        FakeLanceNamespace namespace = describing(LOCATION, LOCATION);
        namespace.listTableVersions = pages(
                new ListTableVersionsResponse().versions(Arrays.asList(new TableVersion().version(1L),
                        new TableVersion().version(2L))).pageToken("p2"),
                new ListTableVersionsResponse().versions(Collections.singletonList(new TableVersion().version(3L))));
        LanceNamespaceClient client = client(namespace);
        LanceTableAccess access = client.resolveTableAccess("default", "items");
        Assertions.assertEquals(3, client.listManagedVersions(access, Optional.empty()).size());
        Assertions.assertNull(namespace.versionListings.get(0).getLimit());
        Assertions.assertNull(namespace.versionListings.get(0).getBranch());

        namespace.describeTableVersion = request -> new DescribeTableVersionResponse().version(
                new TableVersion().version(request.getVersion() + 1));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> client.describeManagedVersion(access, Optional.of("dev"), 2)).getMessage()
                .startsWith("Lance namespace described another version than 2"));
        Assertions.assertEquals("dev", namespace.versionDescribes.get(0).getBranch());
    }

    /** A branch's directory is joined as Lance joins it, and branchOf reads the branch back. */
    @Test
    void branchUriFollowsLance() {
        Assertions.assertEquals("s3://b/t.lance/tree/dev", LanceCatalogClient.branchUri("s3://b/t.lance", "dev"));
        Assertions.assertEquals("s3://b/t.lance/tree/dev", LanceCatalogClient.branchUri("s3://b/t.lance/", "dev"));
        Assertions.assertEquals("s3://b/t.lance/tree/feature/x",
                LanceCatalogClient.branchUri("s3://b/t.lance", "feature/x"));
        // Lance appends path segments before a query string.
        Assertions.assertEquals("s3+ddb://b/t.lance/tree/dev?ddbTableName=t",
                LanceCatalogClient.branchUri("s3+ddb://b/t.lance?ddbTableName=t", "dev"));
        for (String root : new String[] {"s3://b/t.lance", "s3://b/t.lance?sig=abc", "file:///tmp/t.lance"}) {
            for (String branch : new String[] {"dev", "feature/x"}) {
                Assertions.assertEquals(Optional.of(branch),
                        LanceCatalogClient.branchOf(LanceCatalogClient.branchUri(root, branch), root), root);
            }
            Assertions.assertEquals(Optional.empty(), LanceCatalogClient.branchOf(root, root));
        }
        Assertions.assertThrows(DorisConnectorException.class,
                () -> LanceCatalogClient.branchOf("s3://b/other.lance", "s3://b/t.lance"));
    }

    private static FakeLanceNamespace describing(String location, String tableUri) {
        return new FakeLanceNamespace().describing(new DescribeTableResponse()
                .location(location).tableUri(tableUri).managedVersioning(true));
    }

    /** Answers the version listings with {@code responses}, in order. */
    private static Function<ListTableVersionsRequest, ListTableVersionsResponse> pages(
            ListTableVersionsResponse... responses) {
        Iterator<ListTableVersionsResponse> next = Arrays.asList(responses).iterator();
        return request -> next.next();
    }

    private static LanceNamespaceClient client(FakeLanceNamespace namespace) {
        return new LanceNamespaceClient(namespace, true, "default", Collections.emptyList(),
                Collections.emptyList(), 60, () -> TimeUnit.MILLISECONDS.toNanos(1_000_000));
    }
}
