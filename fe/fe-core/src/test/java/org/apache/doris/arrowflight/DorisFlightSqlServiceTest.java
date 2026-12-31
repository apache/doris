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

import org.apache.doris.common.Config;

import com.google.common.io.CountingInputStream;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.protobuf.ByteString;
import io.grpc.BinaryLog;
import io.grpc.KnownLength;
import io.grpc.MethodDescriptor;
import io.grpc.ServerBuilder;
import io.grpc.ServerMethodDefinition;
import org.apache.arrow.flight.FlightGrpcUtils;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.auth.ServerAuthHandler;
import org.apache.arrow.flight.impl.Flight.FlightData;
import org.apache.arrow.flight.impl.Flight.FlightDescriptor;
import org.apache.arrow.flight.impl.FlightServiceGrpc;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

public class DorisFlightSqlServiceTest {

    private static final int BUFFER_LIMIT = 16 * 1024 * 1024;

    private static final class UncompressedMessage extends ByteArrayInputStream implements KnownLength {
        UncompressedMessage(byte[] bytes) {
            super(bytes);
        }
    }

    // Apply the production gRPC registration to Arrow's real request decoder.
    private static MethodDescriptor<?, ?> uploadMethod(BufferAllocator allocator, String name) {
        ServerBuilder<?> builder = Mockito.mock(ServerBuilder.class);
        DorisFlightSqlService.configureGrpc(builder);
        ArgumentCaptor<BinaryLog> hook = ArgumentCaptor.forClass(BinaryLog.class);
        Mockito.verify(builder).setBinaryLog(hook.capture());
        ServerMethodDefinition<?, ?> method = FlightGrpcUtils.createFlightService(allocator,
                new NoOpFlightProducer(), ServerAuthHandler.NO_OP, MoreExecutors.newDirectExecutorService())
                .bindService().getMethod(MethodDescriptor.generateFullMethodName(FlightServiceGrpc.SERVICE_NAME, name));
        return hook.getValue().wrapMethodDefinition(method).getMethodDescriptor();
    }

    private static byte[] upload(int bodyBytes) {
        return FlightData.newBuilder().setAppMetadata(ByteString.copyFrom(new byte[1024]))
                .setDataBody(ByteString.copyFrom(new byte[bodyBytes])).build().toByteArray();
    }

    private static void assertRejected(MethodDescriptor<?, ?> descriptor, InputStream input) {
        RuntimeException error = Assertions.assertThrows(RuntimeException.class, () -> descriptor.parseRequest(input));
        FlightRuntimeException cause = Assertions.assertInstanceOf(FlightRuntimeException.class, error.getCause());
        Assertions.assertEquals(FlightStatusCode.RESOURCE_EXHAUSTED, cause.status().code());
    }

    @Test
    public void rejectedUploadReleasesPreviouslyDecodedMetadata() throws Exception {
        byte[] frame = upload(BUFFER_LIMIT + 1);
        try (BufferAllocator allocator = DorisFlightSqlService.inboundAllocator()) {
            MethodDescriptor<?, ?> descriptor = uploadMethod(allocator, "DoPut");
            long baseline = allocator.getAllocatedMemory();
            for (int i = 0; i < 2; ++i) {
                assertRejected(descriptor, new UncompressedMessage(frame));
                Assertions.assertEquals(baseline, allocator.getAllocatedMemory());
            }
        }
    }

    private static CountingInputStream gzipInput(byte[] frame) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(bytes)) {
            gzip.write(frame);
        }
        return new CountingInputStream(new GZIPInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    }

    @Test
    public void compressedSchemaIsNotAnArrowDataBuffer() throws Exception {
        Schema schema = new Schema(Collections.emptyList(), Collections.singletonMap("note", "x".repeat(BUFFER_LIMIT)));
        byte[] frame = FlightData.newBuilder()
                .setDataHeader(ByteString.copyFrom(MessageSerializer.serializeMetadata(schema, IpcOption.DEFAULT)))
                .build().toByteArray();
        try (BufferAllocator allocator = DorisFlightSqlService.inboundAllocator()) {
            MethodDescriptor<?, ?> descriptor = uploadMethod(allocator, "DoPut");
            try (CountingInputStream input = gzipInput(frame);
                    AutoCloseable message = (AutoCloseable) descriptor.parseRequest(input)) {
                Assertions.assertEquals(frame.length, input.getCount());
            }
        }
    }

    @Test
    public void compressedDescriptorDoesNotExemptFollowingMetadata() throws Exception {
        ByteString large = ByteString.copyFrom(new byte[BUFFER_LIMIT + 1]);
        FlightDescriptor descriptor = FlightDescriptor.newBuilder().setType(FlightDescriptor.DescriptorType.CMD)
                .setCmd(large).build();
        byte[] frame = FlightData.newBuilder().setFlightDescriptor(descriptor).setAppMetadata(large)
                .build().toByteArray();
        try (BufferAllocator allocator = DorisFlightSqlService.inboundAllocator();
                CountingInputStream input = gzipInput(frame)) {
            assertRejected(uploadMethod(allocator, "DoPut"), input);
            Assertions.assertEquals(frame.length - large.size(), input.getCount());
            Assertions.assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    public void compressedUploadChecksEachBufferBeforeReadingIt() throws Exception {
        try (BufferAllocator allocator = DorisFlightSqlService.inboundAllocator()) {
            int bodySize = BUFFER_LIMIT + 1;
            byte[] frame = upload(bodySize);
            for (String method : Arrays.asList("DoPut", "DoExchange")) {
                try (CountingInputStream input = gzipInput(frame)) {
                    assertRejected(uploadMethod(allocator, method), input);
                    Assertions.assertEquals(frame.length - bodySize, input.getCount());
                    Assertions.assertEquals(0, allocator.getAllocatedMemory());
                }
            }
            // The whole message exceeds the limit, but each individual buffer fits.
            MethodDescriptor<?, ?> descriptor = uploadMethod(allocator, "DoPut");
            try (CountingInputStream input = gzipInput(upload(BUFFER_LIMIT));
                    AutoCloseable message = (AutoCloseable) descriptor.parseRequest(input)) {
                Assertions.assertTrue(allocator.getAllocatedMemory() >= BUFFER_LIMIT);
            }
            Assertions.assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    public void testTicketRetentionReservesAnActiveTokenSlot() {
        Assertions.assertTrue(DorisFlightSqlService.ticketRetentionWarning(10800, 12, 6).isEmpty());
        Assertions.assertTrue(DorisFlightSqlService.ticketRetentionWarning(1, 12, 1).isPresent());
        Assertions.assertTrue(DorisFlightSqlService.ticketRetentionWarning(3600, 1, 2).isEmpty());
        String warning = DorisFlightSqlService.ticketRetentionWarning(3601, 1, 2).orElseThrow();
        Assertions.assertTrue(warning.contains("token_queue_size to at least 3"));
        Assertions.assertTrue(DorisFlightSqlService.ticketRetentionWarning(86400, 1, 25).isEmpty());
        // TokenManager clamps nonpositive generation periods to one hour.
        Assertions.assertTrue(DorisFlightSqlService.ticketRetentionWarning(10800, 0, 4).isEmpty());
        Assertions.assertTrue(DorisFlightSqlService.ticketRetentionWarning(10800, 0, 3).isPresent());
    }

    // The former token cache's settings are no longer read: a fe.conf that still tunes them is told so
    // at startup, by name and value, and one that leaves them alone is not.
    @Test
    public void testIgnoredTokenSettingsNameOnlyWhatDiffersFromTheDefault() {
        Assertions.assertEquals(Collections.emptyList(), DorisFlightSqlService.ignoredTokenSettings(
                DorisFlightSqlService.DEFAULT_TOKEN_CACHE_SIZE, DorisFlightSqlService.DEFAULT_TOKEN_ALIVE_TIME_SECOND));
        Assertions.assertEquals(Collections.singletonList("arrow_flight_token_cache_size=10"),
                DorisFlightSqlService.ignoredTokenSettings(10, DorisFlightSqlService.DEFAULT_TOKEN_ALIVE_TIME_SECOND));
        Assertions.assertEquals(Collections.singletonList("arrow_flight_token_alive_time_second=3600"),
                DorisFlightSqlService.ignoredTokenSettings(DorisFlightSqlService.DEFAULT_TOKEN_CACHE_SIZE, 3600));
        Assertions.assertEquals(
                Arrays.asList("arrow_flight_token_cache_size=0", "arrow_flight_token_alive_time_second=0"),
                DorisFlightSqlService.ignoredTokenSettings(0, 0));
    }

    // The defaults the startup check compares against are the fields' own, so that an untouched
    // fe.conf is never reported.
    @Test
    public void testDefaultsMatchTheConfigFields() {
        Assertions.assertEquals(DorisFlightSqlService.DEFAULT_TOKEN_CACHE_SIZE, Config.arrow_flight_token_cache_size);
        Assertions.assertEquals(DorisFlightSqlService.DEFAULT_TOKEN_ALIVE_TIME_SECOND,
                Config.arrow_flight_token_alive_time_second);
    }
}
