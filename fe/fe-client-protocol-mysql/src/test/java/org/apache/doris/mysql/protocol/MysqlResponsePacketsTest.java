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

import org.apache.doris.common.ErrorCode;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.MysqlServerStatusFlag;
import org.apache.doris.qe.QueryState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

/**
 * The packet that each state of a command turns into, with the values of the state in it. The expected bytes are
 * written down from the MySQL protocol; numbers are little-endian.
 */
public class MysqlResponsePacketsTest {
    @Test
    public void testOk() {
        QueryState state = new QueryState();
        state.setOk(7, 3, "txn=1");
        state.serverStatus = MysqlServerStatusFlag.SERVER_MORE_RESULTS_EXISTS;

        // header, affected rows, last insert id, status flags, warnings, info with its length
        assertPacket(state, 0x00, 7, 0, 0x08, 0, 3, 0, 5, 't', 'x', 'n', '=', '1');
    }

    @Test
    public void testEof() {
        QueryState state = new QueryState();
        state.setEof();
        state.serverStatus = MysqlServerStatusFlag.SERVER_STATUS_LAST_ROW_SENT;

        // header, warnings, status flags
        assertPacket(state, 0xFE, 0, 0, 0x80, 0);
    }

    @Test
    public void testError() {
        QueryState state = new QueryState();
        state.setError(ErrorCode.ERR_BAD_DB_ERROR, "no db");

        // header, error code 1049, SQL state, message
        assertPacket(state, 0xFF, 0x19, 0x04, '#', '4', '2', '0', '0', '0', 'n', 'o', ' ', 'd', 'b');
    }

    @Test
    public void testNothingToSend() {
        QueryState state = new QueryState();
        state.setNoop();

        Assertions.assertNull(MysqlResponsePackets.of(state));
    }

    private static void assertPacket(QueryState state, int... expected) {
        MysqlSerializer serializer = MysqlSerializer.newInstance(
                new MysqlCapability(MysqlCapability.Flag.CLIENT_PROTOCOL_41.getFlagBit()));
        MysqlResponsePackets.of(state).writeTo(serializer);
        ByteBuffer actual = serializer.toByteBuffer();
        int[] bytes = new int[actual.remaining()];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = Byte.toUnsignedInt(actual.get());
        }
        Assertions.assertArrayEquals(expected, bytes);
    }
}
