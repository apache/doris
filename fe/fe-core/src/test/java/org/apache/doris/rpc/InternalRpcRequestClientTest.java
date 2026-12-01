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

import com.google.common.collect.ImmutableMap;
import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.security.KeyFactory;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

class InternalRpcRequestClientTest {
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

    private void exercise(boolean internal) throws Exception {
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
                        if (handshakeStatus.isOk()) {
                            listener.onMessage((RespT) handshakeResponse);
                        }
                        listener.onClose(handshakeStatus, new Metadata());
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
