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

package org.apache.doris.qe;

import org.apache.doris.arrowflight.DorisFlightSqlService;
import org.apache.doris.common.FeConstants;
import org.apache.doris.service.ExecuteEnv;

import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.Location;
import org.apache.arrow.memory.RootAllocator;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.BindException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Starts and stops the servers that clients connect to, MySQL and Arrow Flight SQL.
 *
 * <p>The frontend of {@code TestWithFeService} does not start them, and this test does not use that
 * frontend: its heartbeat runs {@code df} every second, and for a moment such a child process holds
 * a copy of every socket, so a port could still accept connections right after its server stopped.
 */
public class QeServiceTest {
    private boolean prevRunningUnitTest;
    private int mysqlPort;
    private int flightPort;
    private QeService service;

    @BeforeEach
    public void setUp() throws IOException {
        // Lets ConnectContext.init() do without a running FE when a client connects.
        prevRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        mysqlPort = freePort(10000);
        flightPort = freePort(20000);
        service = new QeService(mysqlPort, flightPort, ExecuteEnv.getInstance().getScheduler());
    }

    @AfterEach
    public void tearDown() {
        service.stop();
        FeConstants.runningUnitTest = prevRunningUnitTest;
    }

    @Test
    public void testBothServersRunUntilStopped() throws Exception {
        service.start();
        assertServesMysql(mysqlPort);
        assertServesFlightSql(flightPort);

        service.stop();
        assertClosed(mysqlPort);
        assertClosed(flightPort);

        // A second stop does nothing.
        service.stop();
    }

    @Test
    public void testFlightSqlPortMinusOneStartsOnlyMysql() throws Exception {
        service = new QeService(mysqlPort, -1, ExecuteEnv.getInstance().getScheduler());
        try (MockedConstruction<DorisFlightSqlService> flightServers =
                Mockito.mockConstruction(DorisFlightSqlService.class)) {
            service.start();
            Assertions.assertEquals(0, flightServers.constructed().size());
        }
        assertServesMysql(mysqlPort);

        service.stop();
        assertClosed(mysqlPort);
    }

    // DorisFE exits when start() throws.
    @Test
    public void testStartFailsWhenMysqlPortIsInUse() throws Exception {
        try (ServerSocket other = new ServerSocket(mysqlPort)) {
            Exception e = Assertions.assertThrows(IllegalStateException.class, service::start);
            Assertions.assertEquals("mysql server start failed", e.getMessage());
        }
        // MySQL starts first, so Arrow Flight SQL had not started yet.
        assertClosed(flightPort);
    }

    @Test
    public void testStartFailsWhenFlightSqlPortIsInUse() throws Exception {
        try (ServerSocket other = new ServerSocket(flightPort)) {
            Exception e = Assertions.assertThrows(IllegalStateException.class, service::start);
            Assertions.assertEquals("arrow flight sql server start failed", e.getMessage());
        }
        assertServesMysql(mysqlPort);

        service.stop();
        assertClosed(mysqlPort);
    }

    /**
     * Finds a port that nothing listens on, among the 10000 ports from {@code first} on. The callers
     * stay below 32768, where Linux and macOS do not take ports for outgoing connections.
     */
    private static int freePort(int first) throws IOException {
        while (true) {
            int port = first + ThreadLocalRandom.current().nextInt(10000);
            try (ServerSocket socket = new ServerSocket()) {
                // With this option, macOS would let the port be bound although another process
                // listens on it at 127.0.0.1, and the clients below would reach that process.
                socket.setReuseAddress(false);
                socket.bind(new InetSocketAddress(port));
                return port;
            } catch (BindException e) {
                // In use, try another one.
            }
        }
    }

    // The MySQL server speaks first.
    private static void assertServesMysql(int port) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(10000);
            DataInputStream greeting = new DataInputStream(socket.getInputStream());
            greeting.skipNBytes(3);
            Assertions.assertEquals(0, greeting.readByte(), "sequence number of the packet");
            Assertions.assertEquals(10, greeting.readByte(), "protocol version");
        }
    }

    // The Arrow Flight SQL server refuses a call that carries no credentials.
    private static void assertServesFlightSql(int port) throws Exception {
        try (RootAllocator allocator = new RootAllocator();
                FlightClient client = FlightClient.builder(allocator,
                        Location.forGrpcInsecure("127.0.0.1", port)).build()) {
            FlightRuntimeException e = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> client.listActions().iterator().hasNext());
            Assertions.assertEquals(FlightStatusCode.UNAUTHENTICATED, e.status().code());
        }
    }

    private static void assertClosed(int port) {
        // gRPC can report its end a moment before its event loop closes the listening socket.
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                Assertions.assertThrows(ConnectException.class, () -> new Socket("127.0.0.1", port).close()));
    }
}
