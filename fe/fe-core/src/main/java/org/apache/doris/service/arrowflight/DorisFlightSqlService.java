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

package org.apache.doris.service.arrowflight;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.service.arrowflight.auth2.FlightBearerTokenAuthenticator;
import org.apache.doris.service.arrowflight.auth2.FlightRemoteIpServerStreamTracer;
import org.apache.doris.service.arrowflight.sessions.FlightSessionsManager;
import org.apache.doris.service.arrowflight.sessions.FlightSessionsWithTokenManager;
import org.apache.doris.service.arrowflight.tokens.FlightTokenManager;
import org.apache.doris.service.arrowflight.tokens.FlightTokenManagerImpl;

import com.google.common.io.ByteStreams;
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
import java.util.function.Consumer;

/**
 * flight sql protocol implementation based on nio.
 */
public class DorisFlightSqlService {
    private static final Logger LOG = LogManager.getLogger(DorisFlightSqlService.class);
    private static final String GRPC_BUILDER_CONSUMER = "grpc.builderConsumer";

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

        // Overrides InputStream.readNBytes(int) on JDK 17. The FE compiles against the Java 8 API,
        // so use a bounded stream and grow the array only as bytes arrive.
        public byte[] readNBytes(int length) throws IOException {
            // The two exempt fields have single-byte tags. Ignore the varint continuation bit.
            int field = WireFormat.getTagFieldNumber(tagByte & 0x7f);
            if (field != FlightData.DATA_HEADER_FIELD_NUMBER && field != FlightData.FLIGHT_DESCRIPTOR_FIELD_NUMBER) {
                checkBufferSize(length);
            }
            return ByteStreams.toByteArray(ByteStreams.limit(in, length));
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
            MethodDescriptor.Marshaller<Req> decoder = new MethodDescriptor.Marshaller<Req>() {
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
    private final FlightTokenManager flightTokenManager;
    private final FlightSessionsManager flightSessionsManager;
    private volatile boolean running;

    public DorisFlightSqlService(int port) {
        ExtensionTypeRegistry.register(UuidType.INSTANCE);
        BufferAllocator allocator = inboundAllocator();
        // arrow flight sql is a stateless protocol, connection is usually not actively disconnected.
        // bearer token is evict from the cache will unregister ConnectContext.
        this.flightTokenManager = new FlightTokenManagerImpl(
                Math.min(Config.arrow_flight_max_connections, Config.arrow_flight_token_cache_size),
                Config.arrow_flight_token_alive_time_second);
        this.flightSessionsManager = new FlightSessionsWithTokenManager(flightTokenManager);

        DorisFlightSqlProducer producer = new DorisFlightSqlProducer(
                Location.forGrpcInsecure(FrontendOptions.getLocalHostAddress(), port), flightSessionsManager);
        flightServer = FlightServer.builder(allocator, Location.forGrpcInsecure("0.0.0.0", port), producer)
                .transportHint(GRPC_BUILDER_CONSUMER, (Consumer<ServerBuilder<?>>) DorisFlightSqlService::configureGrpc)
                .headerAuthenticator(new FlightBearerTokenAuthenticator(flightTokenManager,
                        Env.getCurrentEnv().getAuthenticatorManager())).build();
        LOG.info("Arrow Flight SQL service is created, port: {}, arrow_flight_max_connections: {}，"
                        + "arrow_flight_token_alive_time_second: {}", port, Config.arrow_flight_max_connections,
                Config.arrow_flight_token_alive_time_second);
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
