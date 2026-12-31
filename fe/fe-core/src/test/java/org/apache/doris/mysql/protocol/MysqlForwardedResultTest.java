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

package org.apache.doris.mysql.protocol;

import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.qe.protocol.RecordingMysqlChannel.RecordedPacket;
import org.apache.doris.thrift.TMasterOpResult;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/** The packets of a forwarded statement, as they are sent to a client that negotiated CLIENT_DEPRECATE_EOF. */
public class MysqlForwardedResultTest {
    private static final byte[] COLUMN_COUNT = {1};
    private static final byte[] COLUMN = {3, 'd', 'e', 'f'};
    private static final byte[] ROW = {0, 0, 42};
    // Both have 3 warnings and the server status 2. This client expects the second one.
    private static final byte[] EOF = {(byte) 0xFE, 3, 0, 2, 0};
    private static final byte[] RESULT_SET_END = {(byte) 0xFE, 0, 0, 2, 0, 3, 0, 0};
    private static final byte[] EMPTY_RESULT_SET_END = {(byte) 0xFE, 0, 0, 0, 0, 0, 0, 0};
    private static final byte[] ERROR = {(byte) 0xFF, 1, 2};

    @Test
    public void testOldMasterPacketMatrix() throws IOException {
        // Whether the master knows CLIENT_DEPRECATE_EOF. It does not know about cursors.
        for (boolean deprecateEof : new boolean[] {true, false}) {
            for (boolean cursor : new boolean[] {false, true}) {
                for (String version : new String[] {"8.2.0", "9.4.0", "9.5.0"}) {
                    for (boolean rows : new boolean[] {false, true}) {
                        List<byte[]> returned = Lists.newArrayList(COLUMN_COUNT, COLUMN);
                        List<byte[]> expected = Lists.newArrayList(COLUMN_COUNT, COLUMN);
                        if (!deprecateEof) {
                            returned.add(EOF);
                        }
                        if (cursor && !version.equals("9.5.0")) {
                            expected.add(deprecateEof ? EMPTY_RESULT_SET_END : RESULT_SET_END);
                        }
                        if (rows) {
                            returned.add(ROW);
                            expected.add(ROW);
                        }
                        TMasterOpResult result = result(deprecateEof ? RESULT_SET_END : EOF, returned);
                        result.setStatus("EOF");
                        result.setStatusCode(1105); // production successful SELECT mapping

                        assertSent(expected, cursor, version, result);

                        Assertions.assertArrayEquals(RESULT_SET_END, result.getPacket());
                        // It is changed only once.
                        List<ByteBuffer> changed = result.getQueryResultBufList();
                        send(cursor, version, result);
                        Assertions.assertSame(changed, result.getQueryResultBufList());
                    }
                }
            }
        }
    }

    @Test
    public void testOnlyAConfirmedResultIsSentAsItIs() throws IOException {
        List<byte[]> returned = List.of(COLUMN_COUNT, COLUMN, ROW);
        List<byte[]> changed = List.of(COLUMN_COUNT, COLUMN, EMPTY_RESULT_SET_END, ROW);

        assertSent(changed, true, "8.2.0", result(RESULT_SET_END, returned));
        assertSent(changed, true, "8.2.0", result(RESULT_SET_END, returned).setClientDeprecatedEofApplied(false));
        assertSent(returned, true, "8.2.0", result(RESULT_SET_END, returned).setClientDeprecatedEofApplied(true));
    }

    // The length of a value of 16 MB or more starts with the same byte as an EOF packet.
    @Test
    public void testALongValueIsNotTakenForAnEof() throws IOException {
        byte[] row = {(byte) 0xFE, 0, 0, 0, 1, 0, 0, 0, 0, 'x'};
        assertSent(List.of(COLUMN_COUNT, COLUMN, EMPTY_RESULT_SET_END, row), true, "8.2.0",
                result(RESULT_SET_END, List.of(COLUMN_COUNT, COLUMN, row)));
    }

    @Test
    public void testOkAndErrorAreNotRebuilt() throws IOException {
        for (byte[] packet : new byte[][] {{0, 7, 0, 2, 0, 3, 0, 4, 'i', 'n', 'f', 'o'}, ERROR}) {
            // The master sets no list if there is no result set.
            for (TMasterOpResult result : new TMasterOpResult[] {
                    new TMasterOpResult().setPacket(packet), result(packet, List.of())}) {
                assertSent(List.of(), true, "8.2.0", result);
                Assertions.assertArrayEquals(packet, result.getPacket());
            }
        }
    }

    @Test
    public void testAnErrorCanFollowIncompleteMetadata() throws IOException {
        List<byte[]> oneOfTwoColumns = List.of(new byte[] {2}, COLUMN);
        TMasterOpResult failed = result(ERROR, oneOfTwoColumns);

        assertSent(oneOfTwoColumns, true, "8.2.0", failed);

        Assertions.assertArrayEquals(ERROR, failed.getPacket());
        Assertions.assertThrows(IllegalStateException.class,
                () -> send(true, "8.2.0", result(RESULT_SET_END, oneOfTwoColumns)));
    }

    private static TMasterOpResult result(byte[] last, List<byte[]> packets) {
        List<ByteBuffer> buffers = new ArrayList<>();
        packets.forEach(packet -> buffers.add(ByteBuffer.wrap(packet)));
        return new TMasterOpResult().setPacket(last).setQueryResultBufList(buffers);
    }

    private static void assertSent(List<byte[]> expected, boolean cursor, String connector, TMasterOpResult result)
            throws IOException {
        byte[][] sent = send(cursor, connector, result);
        Assertions.assertArrayEquals(expected.toArray(), sent, () -> "cursor " + cursor + ", Connector/J " + connector
                + ", " + Arrays.deepToString(sent));
    }

    private static byte[][] send(boolean cursor, String connector, TMasterOpResult result) throws IOException {
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        channel.setClientDeprecatedEOF();
        MysqlProtocolAdapter adapter = new MysqlProtocolAdapter(channel);
        adapter.setCapability(MysqlCapability.DEFAULT_CAPABILITY);
        adapter.setCursorFetchRequested(cursor);
        ConnectContext ctx = new ConnectContext(adapter);
        ctx.setConnectAttributes(Map.of("_client_name", "MySQL Connector/J", "_client_version", connector));
        MysqlForwardedResult.send(ctx, adapter, result);
        return channel.getOutbound().stream().map(RecordedPacket::getPayload).toArray(byte[][]::new);
    }
}
