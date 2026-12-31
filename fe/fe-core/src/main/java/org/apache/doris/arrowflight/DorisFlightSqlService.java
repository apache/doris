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

package org.apache.doris.arrowflight;

import org.apache.doris.arrowflight.auth2.FlightBearerTokenAuthenticator;
import org.apache.doris.arrowflight.auth2.FlightRemoteIpServerStreamTracer;
import org.apache.doris.arrowflight.sessions.FlightSessionsInConnectPool;
import org.apache.doris.arrowflight.sessions.FlightSessionsManager;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.qe.ConnectPoolMgr;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendOptions;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.google.protobuf.WireFormat;
import io.grpc.BinaryLog;
import io.grpc.Channel;
import io.grpc.KnownLength;
import io.grpc.MethodDescriptor;
import io.grpc.ServerBuilder;
import io.grpc.ServerMethodDefinition;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.impl.Flight.FlightData;
import org.apache.arrow.flight.impl.FlightServiceGrpc;
import org.apache.arrow.memory.AllocationListener;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.extension.UuidType;
import org.apache.arrow.vector.types.pojo.ExtensionTypeRegistry;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * flight sql protocol implementation based on nio.
 */
public class DorisFlightSqlService {
    private static final Logger LOG = LogManager.getLogger(DorisFlightSqlService.class);
    private static final String GRPC_BUILDER_CONSUMER = "grpc.builderConsumer";
    // The defaults of the settings that stopped being read when a bearer token became the credential
    // of exactly one session: what a fe.conf that still sets them is compared against at startup.
    @VisibleForTesting
    static final int DEFAULT_TOKEN_CACHE_SIZE = 4096;
    @VisibleForTesting
    static final int DEFAULT_TOKEN_ALIVE_TIME_SECOND = 86400;

    private static final int MAX_INBOUND_ARROW_BUFFER_BYTES = 16 * 1024 * 1024;

    private static void checkBufferSize(long size) {
        if (size > MAX_INBOUND_ARROW_BUFFER_BYTES) {
            throw CallStatus.RESOURCE_EXHAUSTED.withDescription("Flight input buffer exceeds 16 MiB")
                    .toRuntimeException();
        }
    }

    static RootAllocator inboundAllocator() {
        // Flight uses this allocator for inbound IPC buffers. A gRPC message cap would also
        // reject existing GetSchema, GetFlightInfo and Prepare calls with large SQL descriptors.
        return new RootAllocator(new AllocationListener() {
            @Override
            public void onPreAllocation(long size) {
                checkBufferSize(size);
            }
        }, Long.MAX_VALUE);
    }

    // ArrowMessage.frame in Arrow 20 calls available() before each tag, reads the tag and length
    // one byte at a time, then calls readNBytes for the field. Only app_metadata and data_body
    // become Arrow buffers. A schema or descriptor can be larger than the allocator limit.
    private static final class CompressedFlightData extends FilterInputStream {
        private int tagByte;

        CompressedFlightData(InputStream stream) {
            super(stream);
        }

        @Override
        public int available() throws IOException {
            tagByte = -1;
            return in.available();
        }

        @Override
        public int read() throws IOException {
            int value = in.read();
            if (tagByte == -1) {
                tagByte = value;
            }
            return value;
        }

        @Override
        public byte[] readNBytes(int length) throws IOException {
            // The two exempt fields have single-byte tags. Ignore the varint continuation bit.
            int field = WireFormat.getTagFieldNumber(tagByte & 0x7f);
            if (field != FlightData.DATA_HEADER_FIELD_NUMBER && field != FlightData.FLIGHT_DESCRIPTOR_FIELD_NUMBER) {
                checkBufferSize(length);
            }
            return in.readNBytes(length);
        }
    }

    // Flight registers its own gRPC methods. The BinaryLog hook can wrap their request marshallers
    // before parsing, whereas a ServerInterceptor receives already decoded messages.
    private static final class UploadBufferLimit extends BinaryLog {
        @Override
        public <Req, Resp> ServerMethodDefinition<Req, Resp> wrapMethodDefinition(
                ServerMethodDefinition<Req, Resp> method) {
            MethodDescriptor<Req, Resp> descriptor = method.getMethodDescriptor();
            String name = descriptor.getFullMethodName();
            if (!name.equals(FlightServiceGrpc.getDoPutMethod().getFullMethodName())
                    && !name.equals(FlightServiceGrpc.getDoExchangeMethod().getFullMethodName())) {
                return method;
            }
            MethodDescriptor.Marshaller<Req> decoder = new MethodDescriptor.Marshaller<>() {
                @Override
                public Req parse(InputStream stream) {
                    return descriptor.parseRequest(stream instanceof KnownLength
                            ? stream : new CompressedFlightData(stream));
                }

                @Override
                public InputStream stream(Req request) {
                    return descriptor.streamRequest(request);
                }
            };
            return ServerMethodDefinition.create(descriptor.toBuilder().setRequestMarshaller(decoder).build(),
                    method.getServerCallHandler());
        }

        @Override
        public Channel wrapChannel(Channel channel) {
            return channel;
        }

        @Override
        public void close() {
        }
    }

    static void configureGrpc(ServerBuilder<?> builder) {
        builder.addStreamTracerFactory(new FlightRemoteIpServerStreamTracer.Factory());
        builder.setBinaryLog(new UploadBufferLimit());
    }

    private final FlightServer flightServer;
    private final FlightSessionsManager flightSessionsManager;
    private volatile boolean running;

    /**
     * The settings of the former bearer token cache that fe.conf still sets to something other than
     * their default, as "name=value": a token now lives exactly as long as its session, so neither
     * bounds anything any more, and an operator who tuned them should learn that at startup rather
     * than from a limit that is not where it was left.
     */
    @VisibleForTesting
    static List<String> ignoredTokenSettings(int tokenCacheSize, int tokenAliveTimeSecond) {
        List<String> ignored = Lists.newArrayList();
        if (tokenCacheSize != DEFAULT_TOKEN_CACHE_SIZE) {
            ignored.add("arrow_flight_token_cache_size=" + tokenCacheSize);
        }
        if (tokenAliveTimeSecond != DEFAULT_TOKEN_ALIVE_TIME_SECOND) {
            ignored.add("arrow_flight_token_alive_time_second=" + tokenAliveTimeSecond);
        }
        return ignored;
    }

    @VisibleForTesting
    static Optional<String> ticketRetentionWarning(int lifetimeSeconds, int periodHours, int queueSize) {
        // A ticket can be signed just before rotation. Reserve one slot for the new active token
        // and one per rotation period covered by the ticket, without relying on propagation delays.
        long periodSeconds = TimeUnit.HOURS.toSeconds(Math.max(1, periodHours));
        long required = 1 + (lifetimeSeconds + periodSeconds - 1) / periodSeconds;
        if (queueSize >= required) {
            return Optional.empty();
        }
        return Optional.of("Token rotation may invalidate Arrow Flight tickets before they expire. "
                + "This FE has arrow_flight_ticket_lifetime_seconds=" + lifetimeSeconds
                + ", token_generate_period_hour=" + periodHours + " and token_queue_size=" + queueSize
                + ". For this rotation period, set token_queue_size to at least " + required + " on the master FE.");
    }

    public static void warnIfTicketLifetimeExceedsTokenRetention() {
        ticketRetentionWarning(Config.arrow_flight_ticket_lifetime_seconds, Config.token_generate_period_hour,
                Config.token_queue_size).ifPresent(LOG::warn);
    }

    public DorisFlightSqlService(int port) {
        ExtensionTypeRegistry.register(UuidType.INSTANCE);
        BufferAllocator allocator = inboundAllocator();
        int flightMaxConnections = ConnectPoolMgr.effectiveFlightMaxConnections(
                Config.qe_max_connection, Config.arrow_flight_max_connections);
        if (Config.arrow_flight_max_connections > Config.qe_max_connection) {
            // A fe.conf from before the pools were merged may still carry the old default, 4096: capped
            // to the whole pool, that is exactly the sharing the default of half is there to prevent.
            LOG.warn("arrow_flight_max_connections={} exceeds qe_max_connection={}: Arrow Flight SQL sessions are"
                            + " connections of the one pool, so the sub-quota is capped at {}, the whole pool."
                            + " Flight sessions, which their clients mostly never close, can then hold every"
                            + " connection until wait_timeout and refuse MySQL logins. On an FE that serves both"
                            + " protocols, remove the setting (the default is half of qe_max_connection; 4096 was"
                            + " the default before the pools were merged) or set it below qe_max_connection",
                    Config.arrow_flight_max_connections, Config.qe_max_connection, flightMaxConnections);
        }
        warnIfTicketLifetimeExceedsTokenRetention();
        List<String> ignoredTokenSettings = ignoredTokenSettings(Config.arrow_flight_token_cache_size,
                Config.arrow_flight_token_alive_time_second);
        if (!ignoredTokenSettings.isEmpty()) {
            LOG.warn("{} is set in fe.conf but no longer read and will be removed in a later release: a bearer"
                            + " token of the Arrow Flight SQL server is the credential of exactly one session and"
                            + " lives as long as it, so the sessions are bounded by the connection pool"
                            + " (qe_max_connection, arrow_flight_max_connections, max_user_connections) and end"
                            + " with CloseSession, KILL CONNECTION or wait_timeout; remove the setting",
                    String.join(", ", ignoredTokenSettings));
        }
        // A session is a connection of the one pool, known by its bearer token; the sessions manager is
        // both what issues and validates tokens (the header authenticator) and what the producer
        // resolves a call's session with.
        this.flightSessionsManager = new FlightSessionsInConnectPool(ExecuteEnv.getInstance().getScheduler());

        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure(FrontendOptions.getLocalHostAddress(), port), flightSessionsManager);
        flightServer = FlightServer.builder(allocator, Location.forGrpcInsecure("0.0.0.0", port), producer)
                .transportHint(GRPC_BUILDER_CONSUMER, (Consumer<ServerBuilder<?>>) DorisFlightSqlService::configureGrpc)
                .headerAuthenticator(new FlightBearerTokenAuthenticator(flightSessionsManager,
                        Env.getCurrentEnv().getAuthenticatorManager())).build();
        LOG.info("Arrow Flight SQL service is created, port: {}, arrow_flight_max_connections: {} (effective: {},"
                        + " within qe_max_connection: {})", port,
                Config.arrow_flight_max_connections, flightMaxConnections, Config.qe_max_connection);
    }

    // start Arrow Flight SQL service, return true if success, otherwise false
    public boolean start() {
        try {
            flightServer.start();
            running = true;
            LOG.info("Arrow Flight SQL service is started.");
        } catch (IOException e) {
            LOG.error("Start Arrow Flight SQL service failed.", e);
            return false;
        }
        return true;
    }

    public void stop() {
        if (running) {
            running = false;
            try {
                flightServer.close();
            } catch (InterruptedException e) {
                LOG.warn("close Arrow Flight SQL server failed.", e);
            }
        }
    }
}
