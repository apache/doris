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

import com.github.benmanes.caffeine.cache.Ticker;
import org.apache.arrow.memory.BufferAllocator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.errors.TableAlreadyExistsException;
import org.lance.namespace.errors.TableNotFoundException;
import org.lance.namespace.model.AddColumnsEntry;
import org.lance.namespace.model.AlterColumnsEntry;
import org.lance.namespace.model.AlterTableAddColumnsRequest;
import org.lance.namespace.model.AlterTableAddColumnsResponse;
import org.lance.namespace.model.AlterTableAlterColumnsRequest;
import org.lance.namespace.model.AlterTableAlterColumnsResponse;
import org.lance.namespace.model.AlterTableDropColumnsRequest;
import org.lance.namespace.model.AlterTableDropColumnsResponse;
import org.lance.namespace.model.CreateNamespaceRequest;
import org.lance.namespace.model.CreateNamespaceResponse;
import org.lance.namespace.model.CreateTableRequest;
import org.lance.namespace.model.CreateTableResponse;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.DropNamespaceRequest;
import org.lance.namespace.model.DropNamespaceResponse;
import org.lance.namespace.model.DropTableRequest;
import org.lance.namespace.model.DropTableResponse;
import org.lance.namespace.model.RegisterTableRequest;
import org.lance.namespace.model.RegisterTableResponse;
import org.lance.namespace.model.RenameTableRequest;
import org.lance.namespace.model.RenameTableResponse;
import org.lance.namespace.model.TableExistsRequest;
import org.lance.namespace.model.TableExistsResponse;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class LanceNamespaceClientMutationTest {
    @Test
    public void testRenameUsesTheConfiguredNamespace() {
        RecordingNamespace namespace = new RecordingNamespace();
        client(namespace).renameTable("analytics", "events", "renamed");
        RenameTableRequest request = namespace.request(RenameTableRequest.class);
        Assertions.assertEquals(Arrays.asList("tenant", "analytics", "events"), request.getId());
        Assertions.assertEquals("renamed", request.getNewTableName());
    }

    @Test
    public void testDatabaseMutationRequestsUseConfiguredParentAndModes() {
        RecordingNamespace namespace = new RecordingNamespace();
        LanceNamespaceClient client = client(namespace);
        client.createDatabase("analytics", Collections.singletonMap("owner", "doris"));
        client.dropDatabase("analytics", true, false);
        CreateNamespaceRequest create = namespace.request(CreateNamespaceRequest.class);
        Assertions.assertEquals(Arrays.asList("tenant", "analytics"), create.getId());
        Assertions.assertEquals("Create", create.getMode());
        Assertions.assertEquals("doris", create.getProperties().get("owner"));
        DropNamespaceRequest drop = namespace.request(DropNamespaceRequest.class);
        Assertions.assertEquals("Skip", drop.getMode());
        Assertions.assertEquals("Restrict", drop.getBehavior());
    }

    @Test
    public void testForceDropDatabaseUsesNativeCascade() {
        RecordingNamespace namespace = new RecordingNamespace();
        client(namespace).dropDatabase("analytics", true, true);
        DropNamespaceRequest drop = namespace.request(DropNamespaceRequest.class);
        Assertions.assertEquals(Arrays.asList("tenant", "analytics"), drop.getId());
        Assertions.assertEquals("Skip", drop.getMode());
        Assertions.assertEquals("Cascade", drop.getBehavior());
        Assertions.assertEquals(Collections.singletonList("dropNamespace"), namespace.calls);
    }

    @Test
    public void testTableMutationRequestsUseFullIdentifierAndStorageOptions() {
        RecordingNamespace namespace = new RecordingNamespace();
        LanceNamespaceClient client = client(namespace);
        byte[] arrowStream = new byte[] {1, 2, 3};
        client.createTable("analytics", "events", Collections.singletonMap("purpose", "test"), arrowStream);
        client.dropTable("analytics", "events");
        CreateTableRequest create = namespace.request(CreateTableRequest.class);
        Assertions.assertEquals(Arrays.asList("tenant", "analytics", "events"), create.getId());
        Assertions.assertEquals("Create", create.getMode());
        Assertions.assertEquals("secret", create.getStorageOptions().get("aws_secret_access_key"));
        Assertions.assertArrayEquals(arrowStream, namespace.payload);
        Assertions.assertEquals(Arrays.asList("tenant", "analytics", "events"),
                namespace.request(DropTableRequest.class).getId());
    }

    @Test
    public void testDescribeForDisplayDoesNotVendCredentials() {
        RecordingNamespace namespace = new RecordingNamespace();
        Map<String, String> properties = client(namespace).tableProperties("analytics", "events");
        Assertions.assertEquals("doris", properties.get("owner"));
        DescribeTableRequest request = namespace.request(DescribeTableRequest.class);
        Assertions.assertFalse(request.getVendCredentials());
        Assertions.assertFalse(request.getWithTableUri());
    }

    @Test
    public void testColumnMutationRequestsUseFullIdentifier() {
        RecordingNamespace namespace = new RecordingNamespace();
        LanceNamespaceClient client = client(namespace);
        client.addColumns("analytics", "events", Collections.singletonList(new AddColumnsEntry()
                .name("score").expression("CAST(NULL AS BIGINT)")));
        client.alterColumns("analytics", "events", Collections.singletonList(new AlterColumnsEntry()
                .path("score").dataType("float64").nullable(false).rename("ranking")));
        client.dropColumns("analytics", "events", Collections.singletonList("ranking"));
        AlterTableAddColumnsRequest add = namespace.request(AlterTableAddColumnsRequest.class);
        Assertions.assertEquals(Arrays.asList("tenant", "analytics", "events"), add.getId());
        Assertions.assertEquals("score", add.getNewColumns().get(0).getName());
        Assertions.assertEquals("CAST(NULL AS BIGINT)", add.getNewColumns().get(0).getExpression());
        AlterTableAlterColumnsRequest alter = namespace.request(AlterTableAlterColumnsRequest.class);
        Assertions.assertEquals(Arrays.asList("tenant", "analytics", "events"), alter.getId());
        Assertions.assertEquals("score", alter.getAlterations().get(0).getPath());
        Assertions.assertEquals("float64", alter.getAlterations().get(0).getDataType());
        Assertions.assertFalse(alter.getAlterations().get(0).getNullable());
        Assertions.assertEquals("ranking", alter.getAlterations().get(0).getRename());
        AlterTableDropColumnsRequest drop = namespace.request(AlterTableDropColumnsRequest.class);
        Assertions.assertEquals(Arrays.asList("tenant", "analytics", "events"), drop.getId());
        Assertions.assertEquals(Collections.singletonList("ranking"), drop.getColumns());
    }

    @Test
    public void testRootFilesystemDropRegistersExternalTableAndRetries() {
        RecordingNamespace namespace = failing("dropTable");
        rootFilesystemClient(namespace).dropTable("default", "events");
        Assertions.assertEquals(Arrays.asList("dropTable", "tableExists", "registerTable", "dropTable"),
                namespace.calls);
        Assertions.assertEquals(Collections.singletonList("events"),
                namespace.request(TableExistsRequest.class).getId());
        RegisterTableRequest register = namespace.request(RegisterTableRequest.class);
        Assertions.assertEquals(Collections.singletonList("events"), register.getId());
        Assertions.assertEquals("events.lance", register.getLocation());
        Assertions.assertEquals("Create", register.getMode());
    }

    @Test
    public void testRootFilesystemColumnMutationRegistersExternalTableAndRetries() {
        RecordingNamespace namespace = failing("alterTableAlterColumns");
        rootFilesystemClient(namespace).alterColumns("default", "events", Collections.singletonList(
                new AlterColumnsEntry().path("score").nullable(false)));
        Assertions.assertEquals(Arrays.asList("alterTableAlterColumns", "tableExists", "registerTable",
                "alterTableAlterColumns"), namespace.calls);
    }

    @Test
    public void testConcurrentExternalTableRegistrationStillRetriesMutation() {
        RecordingNamespace namespace = failing("alterTableAddColumns");
        namespace.concurrentRegistration = true;
        rootFilesystemClient(namespace).addColumns("default", "events", Collections.singletonList(
                new AddColumnsEntry().name("score").expression("CAST(NULL AS BIGINT)")));
        Assertions.assertEquals(2, Collections.frequency(namespace.calls, "alterTableAddColumns"));
    }

    @Test
    public void testConcurrentExternalTableRegistrationAtAnotherLocationFails() {
        RecordingNamespace namespace = failing("alterTableAddColumns");
        namespace.concurrentRegistration = true;
        namespace.location = "s3://warehouse/lance_ddl/other.lance";
        Assertions.assertThrows(RuntimeException.class, () -> rootFilesystemClient(namespace).addColumns(
                "default", "events", Collections.singletonList(
                        new AddColumnsEntry().name("score").expression("CAST(NULL AS BIGINT)"))));
        Assertions.assertEquals(1, Collections.frequency(namespace.calls, "alterTableAddColumns"));
    }

    @Test
    public void testMissingRootFilesystemTablePreservesMutationFailure() {
        RecordingNamespace namespace = failing("dropTable");
        namespace.missing = true;
        TableNotFoundException thrown = Assertions.assertThrows(TableNotFoundException.class,
                () -> rootFilesystemClient(namespace).dropTable("default", "events"));
        Assertions.assertSame(namespace.failure, thrown);
        Assertions.assertEquals(Arrays.asList("dropTable", "tableExists"), namespace.calls);
    }

    @Test
    public void testFilesystemChildNamespaceDoesNotRegisterMissingTable() {
        RecordingNamespace namespace = failing("alterTableDropColumns");
        LanceNamespaceClient client = new LanceNamespaceClient(namespace, false, "default",
                Collections.singletonList("tenant"), Collections.emptyList(), 60, Ticker.systemTicker());
        TableNotFoundException thrown = Assertions.assertThrows(TableNotFoundException.class,
                () -> client.dropColumns("default", "events", Collections.singletonList("score")));
        Assertions.assertSame(namespace.failure, thrown);
        Assertions.assertEquals(Collections.singletonList("alterTableDropColumns"), namespace.calls);
    }

    @Test
    public void testRestRootNamespaceDoesNotRegisterMissingTable() {
        RecordingNamespace namespace = failing("dropTable");
        LanceNamespaceClient client = new LanceNamespaceClient(namespace, true, "default",
                Collections.emptyList(), Collections.emptyList(), 60, Ticker.systemTicker());
        TableNotFoundException thrown = Assertions.assertThrows(TableNotFoundException.class,
                () -> client.dropTable("default", "events"));
        Assertions.assertSame(namespace.failure, thrown);
        Assertions.assertEquals(Collections.singletonList("dropTable"), namespace.calls);
    }

    private static RecordingNamespace failing(String method) {
        RecordingNamespace namespace = new RecordingNamespace();
        namespace.failureMethod = method;
        return namespace;
    }

    private static LanceNamespaceClient client(LanceNamespace namespace) {
        return new LanceNamespaceClient(namespace, true, "default",
                Collections.singletonList("tenant"), Collections.emptyList(), 60, Ticker.systemTicker(),
                "", Collections.singletonMap("aws_secret_access_key", "secret"));
    }

    private static LanceNamespaceClient rootFilesystemClient(LanceNamespace namespace) {
        return new LanceNamespaceClient(namespace, false, "default",
                Collections.emptyList(), Collections.emptyList(), 60, Ticker.systemTicker(),
                "s3://warehouse/lance_ddl", Collections.emptyMap());
    }

    private static final class RecordingNamespace implements LanceNamespace {
        private final List<String> calls = new ArrayList<>();
        private final List<Object> requests = new ArrayList<>();
        private final TableNotFoundException failure = new TableNotFoundException("not registered");
        private String failureMethod;
        private boolean missing;
        private boolean concurrentRegistration;
        private String location = "s3://warehouse/lance_ddl/events.lance";
        private byte[] payload;

        private void record(String method, Object request) {
            calls.add(method);
            requests.add(request);
            if (method.equals(failureMethod) && Collections.frequency(calls, method) == 1) {
                throw failure;
            }
        }

        private <T> T request(Class<T> type) {
            return requests.stream().filter(type::isInstance).map(type::cast).findFirst().orElseThrow();
        }

        @Override
        public void initialize(Map<String, String> properties, BufferAllocator allocator) {
        }

        @Override
        public String namespaceId() {
            return "recording";
        }

        @Override
        public CreateNamespaceResponse createNamespace(CreateNamespaceRequest request) {
            record("createNamespace", request);
            return new CreateNamespaceResponse();
        }

        @Override
        public DropNamespaceResponse dropNamespace(DropNamespaceRequest request) {
            record("dropNamespace", request);
            return new DropNamespaceResponse();
        }

        @Override
        public DropTableResponse dropTable(DropTableRequest request) {
            record("dropTable", request);
            return new DropTableResponse();
        }

        @Override
        public RenameTableResponse renameTable(RenameTableRequest request) {
            record("renameTable", request);
            return new RenameTableResponse();
        }

        @Override
        public AlterTableAddColumnsResponse alterTableAddColumns(AlterTableAddColumnsRequest request) {
            record("alterTableAddColumns", request);
            return new AlterTableAddColumnsResponse();
        }

        @Override
        public AlterTableAlterColumnsResponse alterTableAlterColumns(AlterTableAlterColumnsRequest request) {
            record("alterTableAlterColumns", request);
            return new AlterTableAlterColumnsResponse();
        }

        @Override
        public AlterTableDropColumnsResponse alterTableDropColumns(AlterTableDropColumnsRequest request) {
            record("alterTableDropColumns", request);
            return new AlterTableDropColumnsResponse();
        }

        @Override
        public CreateTableResponse createTable(CreateTableRequest request, byte[] stream) {
            record("createTable", request);
            payload = stream.clone();
            return new CreateTableResponse();
        }

        @Override
        public DescribeTableResponse describeTable(DescribeTableRequest request) {
            record("describeTable", request);
            return new DescribeTableResponse().location(location)
                    .properties(Collections.singletonMap("owner", "doris"));
        }

        @Override
        public TableExistsResponse tableExists(TableExistsRequest request) {
            record("tableExists", request);
            if (missing) {
                throw new TableNotFoundException("dataset does not exist");
            }
            return new TableExistsResponse();
        }

        @Override
        public RegisterTableResponse registerTable(RegisterTableRequest request) {
            record("registerTable", request);
            if (concurrentRegistration) {
                throw new TableAlreadyExistsException("registered concurrently");
            }
            return new RegisterTableResponse();
        }
    }
}
