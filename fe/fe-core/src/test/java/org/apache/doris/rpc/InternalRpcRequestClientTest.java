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

package org.apache.doris.rpc;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.PBackendServiceGrpc;
import org.apache.doris.proto.Types;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.collect.ImmutableMap;
import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Deadline;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.security.KeyFactory;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

class InternalRpcRequestClientTest {
    @ParameterizedTest
    @CsvSource({"publication_io,INTERNAL_ERROR", "publication_thrift,INTERNAL_ERROR",
            "unacknowledged,INTERNAL_ERROR", "probe,THRIFT_RPC_ERROR", "recheck,THRIFT_RPC_ERROR",
            "execution,THRIFT_RPC_ERROR", "publication_deadline,TIMEOUT", "publication_timeout,TIMEOUT"})
    void authorityFailuresRetainTheirOrigin(String source, TStatusCode expected) throws Exception {
        TNetworkAddress address = new TNetworkAddress("backend.example", 8060);
        Backend backend = new Backend(42, address.hostname, 9050);
        backend.setBrpcPort(address.port);
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(system.getBackend(42L)).thenReturn(backend);
        Mockito.when(system.getAllClusterBackendsNoException()).thenReturn(ImmutableMap.of(42L, backend));
        CapturingChannel channel = new CapturingChannel();
        boolean publication = !source.equals("probe") && !source.equals("execution");
        channel.handshakeResponse = Types.PHandShakeResponse.newBuilder()
                .setFrontendKeyRegistered(!publication).build();
        if (source.equals("probe")) {
            channel.handshakeStatus = io.grpc.Status.UNAVAILABLE;
        }
        if (source.equals("execution")) {
            channel.executionStatus = io.grpc.Status.UNAVAILABLE;
        }
        AtomicInteger publications = new AtomicInteger();
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentSystemInfo).thenReturn(system);
            Env current = Mockito.mock(Env.class);
            Mockito.when(current.getClusterId()).thenReturn(7);
            env.when(Env::getCurrentEnv).thenReturn(current);
            BackendServiceClient client = new BackendServiceClient(address, "127.0.0.1", Runnable::run, true, id -> {
                publications.incrementAndGet();
                switch (source) {
                    case "publication_io":
                        throw new IOException("Master publication unavailable");
                    case "publication_thrift":
                        throw new TTransportException("Master transport unavailable");
                    case "publication_deadline":
                        throw io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException();
                    case "publication_timeout":
                        throw new java.util.concurrent.TimeoutException("Master timeout");
                    case "recheck":
                        channel.handshakeStatus = io.grpc.Status.UNAVAILABLE;
                        break;
                    default:
                        break;
                }
            });
            try {
                Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
                Future<?> response = client.execPlanFragmentAsync(
                        InternalService.PExecPlanFragmentRequest.getDefaultInstance(), 42, 0);
                ExecutionException failure = Assertions.assertThrows(ExecutionException.class,
                        () -> response.get(5, TimeUnit.SECONDS));
                Assertions.assertEquals(publication ? 1 : 0, publications.get());
                Assertions.assertEquals(source.equals("execution") ? 1 : 0, channel.executions);
                Assertions.assertEquals(expected, RpcException.classifyFailure(failure));
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void signsEveryLocalExecutionEntry() throws Exception {
        exercise(true);
    }

    @Test
    void leavesRemoteAuthorizationToTheRemoteProvider() throws Exception {
        exercise(false);
    }

    @Test
    void signsRemoteExecutionWithItsBoundDestinationWithoutUsingLocalTopology() throws Exception {
        CapturingChannel channel = new CapturingChannel();
        TNetworkAddress address = new TNetworkAddress("remote.example", 8060);
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            BackendServiceClient client = new BackendServiceClient(address, "127.0.0.1", Runnable::run, false);
            try {
                Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
                InternalService.PExecPlanFragmentRequest plan =
                        InternalService.PExecPlanFragmentRequest.newBuilder().build();
                Types.PUniqueId query = Types.PUniqueId.newBuilder().setHi(1).setLo(2).build();
                client.execPlanFragmentAsync(plan, 43, 7).cancel(true);
                Assertions.assertTrue(verify(channel, 43, 7));
                Assertions.assertFalse(verify(channel, 42, 7));
                Assertions.assertFalse(verify(channel, 43, 8));
                client.execPlanFragmentPrepareAsync(plan, 43, 7).cancel(true);
                Assertions.assertTrue(verify(channel, 43, 7));
                client.execPlanFragmentStartAsync(InternalService.PExecPlanFragmentStartRequest.newBuilder()
                        .setQueryId(query).build(), 43, 7).cancel(true);
                Assertions.assertTrue(verify(channel, 43, 7));
                env.verifyNoInteractions();
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void registrationProbeDistinguishesLegacyRegisteredAndUnregisteredWorkers() throws Exception {
        CapturingChannel channel = new CapturingChannel();
        BackendServiceClient client = new BackendServiceClient(
                new TNetworkAddress("backend.example", 8060), "127.0.0.1", Runnable::run);
        try {
            Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
            Assertions.assertEquals(Boolean.TRUE, client.isFrontendKeyRegistered("probe-key").get());
            Assertions.assertEquals("probe-key", ((Types.PHandShakeRequest) channel.message).getFrontendPublicKey());
            channel.handshakeResponse = Types.PHandShakeResponse.newBuilder().setFrontendKeyRegistered(false).build();
            Assertions.assertEquals(Boolean.FALSE, client.isFrontendKeyRegistered("probe-key").get());
            channel.handshakeResponse = Types.PHandShakeResponse.newBuilder().setFrontendKeyRegistered(true).build();
            Assertions.assertEquals(Boolean.TRUE, client.isFrontendKeyRegistered("probe-key").get());
            channel.handshakeStatus = io.grpc.Status.UNAVAILABLE;
            Assertions.assertNull(client.isFrontendKeyRegistered("probe-key").get());
        } finally {
            client.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({"42,-1", "7,-1", "42,0", "7,0", "42,1", "7,1", "42,2", "7,2"})
    void memberHintPreservesLiveEndpointIdentity(long hint, int phase) throws Exception {
        TNetworkAddress address = new TNetworkAddress("backend.example", 8060);
        Backend backend = new Backend(42, address.hostname, 9050);
        backend.setBrpcPort(address.port);
        Backend other = new Backend(7, "other.example", 9050);
        other.setBrpcPort(address.port);
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(system.getBackend(42L)).thenReturn(backend);
        Mockito.when(system.getBackend(7L)).thenReturn(other);
        Mockito.when(system.getAllClusterBackendsNoException()).thenReturn(ImmutableMap.of(42L, backend, 7L, other));
        CapturingChannel channel = new CapturingChannel();
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentSystemInfo).thenReturn(system);
            Env current = Mockito.mock(Env.class);
            Mockito.when(current.getClusterId()).thenReturn(7);
            env.when(Env::getCurrentEnv).thenReturn(current);
            BackendServiceClient client = new BackendServiceClient(address, "127.0.0.1", Runnable::run);
            try {
                Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
                var plan = InternalService.PExecPlanFragmentRequest.getDefaultInstance();
                Future<?> request;
                if (phase == -1) {
                    client.awaitExecutionAuthority(hint).get(5, TimeUnit.SECONDS);
                    request = client.execPlanFragmentAsync(plan);
                } else if (phase == 0) {
                    request = client.execPlanFragmentAsync(plan, hint, 0);
                } else if (phase == 1) {
                    request = client.execPlanFragmentPrepareAsync(plan, hint, 0);
                } else {
                    request = client.execPlanFragmentStartAsync(InternalService.PExecPlanFragmentStartRequest
                            .newBuilder().setQueryId(Types.PUniqueId.newBuilder().setHi(1).setLo(2)).build(), hint, 0);
                }
                try {
                    Assertions.assertTrue(verify(channel, 42));
                    Assertions.assertFalse(verify(channel, 7));
                    Mockito.verify(system, hint == 42 ? Mockito.never() : Mockito.times(1))
                            .getAllClusterBackendsNoException();
                } finally {
                    request.cancel(true);
                }
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void internalExecutionChecksTargetAuthorityBeforeDispatch() throws Exception {
        exercise(true, true);
    }

    @Test
    void cancellingOneWaiterDoesNotCancelSharedAdmissionOrDispatchItLater() throws Exception {
        TNetworkAddress address = new TNetworkAddress("backend.example", 8060);
        Backend backend = new Backend(42, "backend.example", 9050);
        backend.setBrpcPort(8060);
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(system.getAllClusterBackendsNoException()).thenReturn(ImmutableMap.of(42L, backend));
        Mockito.when(system.getBackend(42L)).thenReturn(backend);
        CapturingChannel channel = new CapturingChannel();
        channel.holdHandshake = true;
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentSystemInfo).thenReturn(system);
            Env current = Mockito.mock(Env.class);
            Mockito.when(current.getClusterId()).thenReturn(7);
            env.when(Env::getCurrentEnv).thenReturn(current);
            BackendServiceClient client = new BackendServiceClient(address, "127.0.0.1", Runnable::run);
            try {
                Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
                var request = InternalService.PExecPlanFragmentRequest.newBuilder().build();
                Future<?> cancelled = client.execPlanFragmentAsync(request);
                Future<?> survivor = client.execPlanFragmentAsync(request);
                Assertions.assertEquals(1, channel.handshakes);
                Assertions.assertEquals(0, channel.executions);
                cancelled.cancel(true);
                channel.completeHandshake();
                Assertions.assertEquals(1, channel.executions);
                Assertions.assertTrue(cancelled.isCancelled());
                survivor.cancel(true);
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void cancellationDuringSigningPreventsALateDispatch() throws Exception {
        TNetworkAddress address = new TNetworkAddress("backend.example", 8060);
        Backend backend = new Backend(42, "backend.example", 9050);
        backend.setBrpcPort(8060);
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(system.getAllClusterBackendsNoException()).thenReturn(ImmutableMap.of(42L, backend));
        Mockito.when(system.getBackend(42L)).thenReturn(backend);
        CapturingChannel channel = new CapturingChannel();
        channel.holdHandshake = true;
        var signing = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class);
                MockedStatic<InternalRpcRequestSigner> signers = Mockito.mockStatic(InternalRpcRequestSigner.class)) {
            env.when(Env::getCurrentSystemInfo).thenReturn(system);
            Env current = Mockito.mock(Env.class);
            Mockito.when(current.getClusterId()).thenReturn(7);
            env.when(Env::getCurrentEnv).thenReturn(current);
            InternalRpcRequestSigner signer = Mockito.mock(InternalRpcRequestSigner.class);
            Mockito.when(signer.getPublicKey()).thenReturn("authority");
            signers.when(InternalRpcRequestSigner::getInstance).thenReturn(signer);
            Mockito.when(signer.sign(Mockito.anyString(), Mockito.anyLong(), Mockito.anyInt(),
                    Mockito.any(MessageLite.class), Mockito.anyLong())).thenAnswer(invocation -> {
                        signing.countDown();
                        Assertions.assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                        return new Metadata();
                    });
            BackendServiceClient client = new BackendServiceClient(address, "127.0.0.1", Runnable::run);
            try {
                Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
                Future<?> pending = client.execPlanFragmentAsync(
                        InternalService.PExecPlanFragmentRequest.newBuilder().build());
                var cancel = executor.submit(() -> {
                    try {
                        Assertions.assertTrue(signing.await(5, TimeUnit.SECONDS));
                        pending.cancel(true);
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    } finally {
                        cancelled.countDown();
                    }
                });
                channel.completeHandshake();
                cancel.get(5, TimeUnit.SECONDS);
                Assertions.assertTrue(pending.isCancelled());
                Assertions.assertEquals(0, channel.executions, "A running admission callback must observe cancellation");
            } finally {
                client.shutdown();
            }
        } finally {
            cancelled.countDown();
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void fragmentAdmissionHonorsTheOriginalQueryDeadline(int phase) throws Exception {
        TNetworkAddress address = new TNetworkAddress("backend.example", 8060);
        Backend backend = new Backend(42, "backend.example", 9050);
        backend.setBrpcPort(8060);
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(system.getAllClusterBackendsNoException()).thenReturn(ImmutableMap.of(42L, backend));
        Mockito.when(system.getBackend(42L)).thenReturn(backend);
        CapturingChannel channel = new CapturingChannel();
        channel.holdHandshake = true;
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentSystemInfo).thenReturn(system);
            Env current = Mockito.mock(Env.class);
            Mockito.when(current.getClusterId()).thenReturn(7);
            env.when(Env::getCurrentEnv).thenReturn(current);
            BackendServiceClient client = new BackendServiceClient(address, "127.0.0.1", Runnable::run);
            try {
                Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
                var request = InternalService.PExecPlanFragmentRequest.newBuilder().build();
                var deadline = Deadline.after(100, TimeUnit.MILLISECONDS);
                Future<?> pending;
                if (phase == 0) {
                    pending = client.execPlanFragmentAsync(request, 0, 0, deadline);
                } else if (phase == 1) {
                    pending = client.execPlanFragmentPrepareAsync(request, 0, 0, deadline);
                } else {
                    pending = client.execPlanFragmentStartAsync(InternalService.PExecPlanFragmentStartRequest.newBuilder()
                            .setQueryId(Types.PUniqueId.newBuilder().setHi(1).setLo(2)).build(), 0, 0, deadline);
                }
                Assertions.assertThrows(ExecutionException.class,
                        () -> pending.get(5, TimeUnit.SECONDS));
                channel.completeHandshake();
                Assertions.assertEquals(0, channel.executions, "Expired admission must not send executable work");
            } finally {
                client.shutdown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void typedPreExecutionRejectionRepairsOnceWithoutResettingDeadline(boolean stillUnpublished) throws Exception {
        TNetworkAddress address = new TNetworkAddress("backend.example", 8060);
        Backend backend = new Backend(42, "backend.example", 9050);
        backend.setBrpcPort(8060);
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(system.getAllClusterBackendsNoException()).thenReturn(ImmutableMap.of(42L, backend));
        Mockito.when(system.getBackend(42L)).thenReturn(backend);
        CapturingChannel channel = new CapturingChannel();
        channel.replyToExecution = true;
        channel.alwaysUnpublished = stillUnpublished;
        AtomicInteger registrations = new AtomicInteger();
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentSystemInfo).thenReturn(system);
            Env current = Mockito.mock(Env.class);
            Mockito.when(current.getClusterId()).thenReturn(7);
            env.when(Env::getCurrentEnv).thenReturn(current);
            BackendServiceClient client = new BackendServiceClient(address, "127.0.0.1", Runnable::run, true,
                    backendId -> {
                        Assertions.assertEquals(42, backendId);
                        registrations.incrementAndGet();
                        channel.handshakeResponse = Types.PHandShakeResponse.newBuilder()
                                .setFrontendKeyRegistered(true).build();
                    });
            try {
                Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
                var request = InternalService.PExecPlanFragmentRequest.newBuilder().build();
                var response = client.execPlanFragmentAsync(request).get(5, TimeUnit.SECONDS);
                Assertions.assertEquals(stillUnpublished, response.getStatus().getRpcAuthRegistrationRequired());
                Assertions.assertEquals(1, registrations.get());
                Assertions.assertEquals(2, channel.executions);
                Assertions.assertSame(channel.executionDeadlines.get(0), channel.executionDeadlines.get(1));
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void timedOutAdmissionCannotInterruptOrDuplicateAJournalOwningRegistration() throws Exception {
        TNetworkAddress address = new TNetworkAddress("backend.example", 8060);
        Backend backend = new Backend(42, "backend.example", 9050);
        backend.setBrpcPort(8060);
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(system.getAllClusterBackendsNoException()).thenReturn(ImmutableMap.of(42L, backend));
        Mockito.when(system.getBackend(42L)).thenReturn(backend);
        CapturingChannel channel = new CapturingChannel();
        channel.handshakeResponse = Types.PHandShakeResponse.newBuilder().setFrontendKeyRegistered(false).build();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        java.util.concurrent.atomic.AtomicBoolean interrupted = new java.util.concurrent.atomic.AtomicBoolean();
        AtomicInteger registrations = new AtomicInteger();
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentSystemInfo).thenReturn(system);
            Env current = Mockito.mock(Env.class);
            Mockito.when(current.getClusterId()).thenReturn(7);
            env.when(Env::getCurrentEnv).thenReturn(current);
            BackendServiceClient client = new BackendServiceClient(address, "127.0.0.1", Runnable::run, true,
                    backendId -> {
                        registrations.incrementAndGet();
                        entered.countDown();
                        try {
                            release.await();
                            channel.handshakeResponse = Types.PHandShakeResponse.newBuilder()
                                    .setFrontendKeyRegistered(true).build();
                        } catch (InterruptedException failure) {
                            interrupted.set(true);
                            throw failure;
                        } finally {
                            completed.countDown();
                        }
                    });
            try {
                Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
                Deencapsulation.setField(client, "execPlanTimeout", 100L);
                var request = InternalService.PExecPlanFragmentRequest.newBuilder().build();
                Future<?> first = client.execPlanFragmentAsync(request);
                Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
                Assertions.assertThrows(ExecutionException.class,
                        () -> first.get(5, TimeUnit.SECONDS));
                Deencapsulation.setField(client, "execPlanTimeout", 2L);
                for (int retry = 0; retry < 1000; retry++) {
                    client.execPlanFragmentAsync(request).cancel(true);
                }
                for (int retry = 0; retry < 20; retry++) {
                    Future<?> expired = client.execPlanFragmentAsync(request);
                    Assertions.assertThrows(ExecutionException.class,
                            () -> expired.get(5, TimeUnit.SECONDS));
                }
                Object owner = Deencapsulation.getField(client, "admission");
                java.util.Set<?> waiters = Deencapsulation.getField(owner, "waiters");
                long detachDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (true) {
                    synchronized (owner) {
                        if (waiters.isEmpty()) {
                            break;
                        }
                    }
                    Assertions.assertTrue(System.nanoTime() < detachDeadline, "Expired waiters must detach");
                    Thread.sleep(1);
                }
                Assertions.assertEquals(1, registrations.get());
                release.countDown();
                Assertions.assertTrue(completed.await(5, TimeUnit.SECONDS));
                Assertions.assertFalse(interrupted.get());
                Assertions.assertEquals(1, registrations.get());
                Assertions.assertEquals(0, channel.executions);
            } finally {
                release.countDown();
                client.shutdown();
            }
        }
    }

    private void exercise(boolean internal) throws Exception {
        exercise(internal, false);
    }

    private void exercise(boolean internal, boolean checkAdmission) throws Exception {
        TNetworkAddress address = new TNetworkAddress("backend.example", 8060);
        Backend backend = new Backend(42, "backend.example", 9050);
        backend.setBrpcPort(8060);
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(system.getAllClusterBackendsNoException()).thenReturn(ImmutableMap.of(42L, backend));
        Mockito.when(system.getBackend(42L)).thenReturn(backend);
        CapturingChannel channel = new CapturingChannel();
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentSystemInfo).thenReturn(system);
            Env current = Mockito.mock(Env.class);
            Mockito.when(current.getClusterId()).thenReturn(7);
            env.when(Env::getCurrentEnv).thenReturn(current);
            BackendServiceClient client = new BackendServiceClient(address, "127.0.0.1", Runnable::run, internal);
            try {
                Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
                InternalService.PExecPlanFragmentRequest plan = InternalService.PExecPlanFragmentRequest.newBuilder()
                        .setRequest(ByteString.copyFromUtf8("authorized plan")).build();
                Types.PUniqueId query = Types.PUniqueId.newBuilder().setHi(1).setLo(2).build();
                List<Function<BackendServiceClient, Future<?>>> entries = List.of(
                        c -> c.execPlanFragmentAsync(plan), c -> c.execPlanFragmentPrepareAsync(plan),
                        c -> c.execPlanFragmentStartAsync(InternalService.PExecPlanFragmentStartRequest.newBuilder()
                                .setQueryId(query).build()),
                        c -> c.testJdbcConnection(InternalService.PJdbcTestConnectionRequest.newBuilder()
                                .setJdbcTable(ByteString.copyFromUtf8("descriptor")).setQueryStr("SELECT 1").build()),
                        c -> c.groupCommitInsert(InternalService.PGroupCommitInsertRequest.newBuilder()
                                .setLoadId(query).setExecPlanFragmentRequest(plan).build()),
                        c -> c.fetchTabletDataAsync(InternalService.PTabletKeyLookupRequest.newBuilder()
                                .setTabletId(1).setOutputExpr(ByteString.copyFromUtf8("output expression")).build()),
                        c -> c.foldConstantExpr(InternalService.PConstantExprRequest.newBuilder()
                                .setRequest(ByteString.copyFromUtf8("constant expression")).build()));
                for (Function<BackendServiceClient, Future<?>> entry : entries) {
                    Future<?> future = entry.apply(client);
                    if (checkAdmission) {
                        Assertions.assertEquals(1, channel.handshakes,
                                "Check this target before execution and share its acknowledged admission");
                    }
                    if (internal) {
                        String key = channel.headers.get(InternalRpcRequestSigner.KEY);
                        Assertions.assertEquals(InternalRpcRequestSigner.getInstance().getPublicKey(), key);
                        Assertions.assertTrue(verify(channel, 42), channel.method);
                    } else {
                        Assertions.assertNull(channel.headers.get(InternalRpcRequestSigner.KEY));
                        Assertions.assertNull(channel.headers.get(InternalRpcRequestSigner.SIGNATURE));
                    }
                    future.cancel(true);
                }
                Mockito.verify(system, internal ? Mockito.times(1) : Mockito.never())
                        .getAllClusterBackendsNoException();
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void refreshesCachedIdentityWhenEndpointIsReused() throws Exception {
        TNetworkAddress address = new TNetworkAddress("backend.example", 8060);
        Backend original = new Backend(42, "backend.example", 9050);
        original.setBrpcPort(8060);
        Backend replacement = new Backend(43, "backend.example", 9050);
        replacement.setBrpcPort(8060);
        AtomicReference<ImmutableMap<Long, Backend>> backends =
                new AtomicReference<>(ImmutableMap.of(42L, original));
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(system.getAllClusterBackendsNoException()).thenAnswer(invocation -> backends.get());
        Mockito.when(system.getBackend(Mockito.anyLong())).thenAnswer(
                invocation -> backends.get().get(invocation.getArgument(0, Long.class)));
        CapturingChannel channel = new CapturingChannel();
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentSystemInfo).thenReturn(system);
            Env current = Mockito.mock(Env.class);
            Mockito.when(current.getClusterId()).thenReturn(7);
            env.when(Env::getCurrentEnv).thenReturn(current);
            BackendServiceClient client = new BackendServiceClient(address, "127.0.0.1", Runnable::run);
            try {
                Deencapsulation.setField(client, "stub", PBackendServiceGrpc.newFutureStub(channel));
                InternalService.PExecPlanFragmentRequest request =
                        InternalService.PExecPlanFragmentRequest.newBuilder().build();
                client.execPlanFragmentAsync(request).cancel(true);
                Assertions.assertTrue(verify(channel, 42));
                backends.set(ImmutableMap.of(43L, replacement));
                client.execPlanFragmentAsync(request).cancel(true);
                Assertions.assertTrue(verify(channel, 43, 7));
                Assertions.assertFalse(verify(channel, 42));
                Mockito.verify(system, Mockito.times(2)).getAllClusterBackendsNoException();
            } finally {
                client.shutdown();
            }
        }
    }

    private static boolean verify(CapturingChannel channel, long backendId) throws Exception {
        return verify(channel, backendId, 7);
    }

    private static boolean verify(CapturingChannel channel, long backendId, int clusterId) throws Exception {
        Signature verifier = Signature.getInstance("Ed25519");
        verifier.initVerify(KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(
                Base64.getDecoder().decode(channel.headers.get(InternalRpcRequestSigner.KEY)))));
        verifier.update(InternalRpcRequestSigner.signingBytes(channel.method, backendId, clusterId, channel.message,
                channel.headers.get(InternalRpcRequestSigner.TIME)));
        return verifier.verify(Base64.getDecoder().decode(channel.headers.get(InternalRpcRequestSigner.SIGNATURE)));
    }

    private static class CapturingChannel extends Channel {
        private Metadata headers;
        private MessageLite message;
        private String method;
        private Types.PHandShakeResponse handshakeResponse = Types.PHandShakeResponse.newBuilder().build();
        private io.grpc.Status handshakeStatus = io.grpc.Status.OK;
        private io.grpc.Status executionStatus = io.grpc.Status.OK;
        private int handshakes;
        private int executions;
        private boolean holdHandshake;
        private boolean replyToExecution;
        private boolean alwaysUnpublished;
        private final java.util.List<Deadline> executionDeadlines = new java.util.ArrayList<>();
        private final java.util.List<ListenerAdapter> held = new java.util.ArrayList<>();

        private interface ListenerAdapter {
            void complete();
        }

        void completeHandshake() {
            held.forEach(ListenerAdapter::complete);
            held.clear();
        }

        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(MethodDescriptor<ReqT, RespT> descriptor,
                CallOptions callOptions) {
            method = descriptor.getBareMethodName();
            return new ClientCall<ReqT, RespT>() {
                private Listener<RespT> listener;

                @Override
                public void start(Listener<RespT> listener, Metadata metadata) {
                    this.listener = listener;
                    headers = metadata;
                }

                @Override
                public void request(int messages) {
                }

                @Override
                public void cancel(String text, Throwable cause) {
                }

                @Override
                @SuppressWarnings("unchecked")
                public void halfClose() {
                    if (method.equals("hand_shake")) {
                        handshakes++;
                        if (holdHandshake) {
                            held.add(() -> {
                                listener.onMessage((RespT) handshakeResponse);
                                listener.onClose(handshakeStatus, new Metadata());
                            });
                            return;
                        }
                        if (handshakeStatus.isOk()) {
                            listener.onMessage((RespT) handshakeResponse);
                        }
                        listener.onClose(handshakeStatus, new Metadata());
                    } else {
                        executions++;
                        executionDeadlines.add(callOptions.getDeadline());
                        if (!executionStatus.isOk()) {
                            listener.onClose(executionStatus, new Metadata());
                            return;
                        }
                        if (replyToExecution) {
                            boolean unpublished = executions == 1 || alwaysUnpublished;
                            if (unpublished) {
                                handshakeResponse = Types.PHandShakeResponse.newBuilder()
                                        .setFrontendKeyRegistered(false).build();
                            }
                            listener.onMessage((RespT) InternalService.PExecPlanFragmentResult.newBuilder()
                                    .setStatus(Types.PStatus.newBuilder().setStatusCode(unpublished ? org.apache.doris.thrift.TStatusCode.NOT_AUTHORIZED.getValue() : 0)
                                            .setRpcAuthRegistrationRequired(unpublished)).build());
                            listener.onClose(io.grpc.Status.OK, new Metadata());
                        }
                    }
                }

                @Override
                public void sendMessage(ReqT request) {
                    message = (MessageLite) request;
                }
            };
        }

        @Override
        public String authority() {
            return "backend.example";
        }
    }
}
