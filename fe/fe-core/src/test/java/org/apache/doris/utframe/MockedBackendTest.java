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

package org.apache.doris.utframe;

import org.apache.doris.thrift.HeartbeatService;
import org.apache.doris.thrift.TBackendInfo;
import org.apache.doris.thrift.TMasterInfo;
import org.apache.doris.thrift.TNetworkAddress;

import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TSocket;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;

class MockedBackendTest {
    @Test
    void heartbeatReportsLiveBackendListeners() throws Exception {
        String host = "127.0.0.1";
        TNetworkAddress fe = new TNetworkAddress(host, 9020);
        MockedBackendFactory.BeThriftService service = new MockedBackendFactory.DefaultBeThriftServiceImpl() {
            @Override
            public void setBackend(MockedBackend backend) {
                super.setBackend(backend);
                // The service is attached before either Thrift server starts. A probe-and-close
                // allocator would let a competing process take either port here.
                assertReserved(backend.getHeartbeatPort());
                assertReserved(backend.getBeThriftPort());
            }

            @Override
            public void init() {
                // This test does not submit agent tasks, so do not start the background worker.
            }
        };
        MockedBackend backend = MockedBackend.startOnEphemeralPorts(host, 8040, 8050, fe, service);
        try (TSocket client = new TSocket(host, backend.getHeartbeatPort(), 5000);
                Socket thrift = new Socket(); Socket brpc = new Socket()) {
            client.open();
            HeartbeatService.Client heartbeat = new HeartbeatService.Client(new TBinaryProtocol(client));
            TBackendInfo info = heartbeat.heartbeat(new TMasterInfo(fe, 1, 1)).getBackendInfo();
            Assertions.assertEquals(backend.getBeThriftPort(), info.getBePort());
            Assertions.assertEquals(backend.getBrpcPort(), info.getBrpcPort());
            Assertions.assertNotEquals(backend.getHeartbeatPort(), info.getBePort());
            Assertions.assertNotEquals(backend.getHeartbeatPort(), info.getBrpcPort());
            Assertions.assertNotEquals(info.getBePort(), info.getBrpcPort());
            thrift.connect(new InetSocketAddress(host, info.getBePort()), 5000);
            brpc.connect(new InetSocketAddress(host, info.getBrpcPort()), 5000);
        } finally {
            backend.stop();
        }
    }

    private static void assertReserved(int port) {
        Assertions.assertThrows(BindException.class, () -> {
            try (ServerSocket competitor = new ServerSocket()) {
                competitor.bind(new InetSocketAddress(port));
            }
        });
    }
}
