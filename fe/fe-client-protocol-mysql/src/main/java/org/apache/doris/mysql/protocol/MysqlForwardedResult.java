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

import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.mysql.MysqlResultSetEndPacket;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.thrift.TMasterOpResult;

import com.google.common.base.Preconditions;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/** The packets in which the master returns the result of a forwarded statement. */
final class MysqlForwardedResult {
    private MysqlForwardedResult() {
    }

    /**
     * Sends the packets of {@code result} to the client, except the last one, {@code result.packet}. Those of an older
     * master, the last one included, are first changed in {@code result} to what this client expects.
     */
    static void send(ConnectContext ctx, MysqlProtocolAdapter adapter, TMasterOpResult result) throws IOException {
        normalize(ctx, adapter, result);
        if (result.isSetQueryResultBufList()) {
            MysqlResultSender sender = adapter.resultSender(ctx);
            for (ByteBuffer packet : result.getQueryResultBufList()) {
                sender.sendRow(packet);
            }
        }
    }

    // An old master cannot add the Connector/J cursor terminator. Normalize its buffered
    // result at the follower, which still has the original execute flag and client capability.
    // DML/DDL OK and ERR packets are retained verbatim, including warnings and load info.
    private static void normalize(ConnectContext ctx, MysqlProtocolAdapter adapter, TMasterOpResult result) {
        if (!adapter.getChannel().clientDeprecatedEOF()
                || (result.isSetClientDeprecatedEofApplied() && result.isClientDeprecatedEofApplied())
                || !result.isSetQueryResultBufList() || result.getQueryResultBufList().isEmpty()) {
            return;
        }
        List<ByteBuffer> packets = new ArrayList<>(result.getQueryResultBufList());
        int metadataEnd = Math.toIntExact(MysqlProto.readVInt(packets.get(0).duplicate())) + 1;
        boolean needsCursorTerminator = adapter.clientConsumesCursorMetadataTerminator(ctx);
        // An execution error may occur after only part of the metadata has been buffered.
        if (metadataEnd > packets.size()) {
            Preconditions.checkState(isErrorPacket(result.packet));
            return;
        }
        boolean hasMetadataTerminator = metadataEnd < packets.size()
                && isEofPacket(packets.get(metadataEnd));
        if (hasMetadataTerminator) {
            ByteBuffer metadata = packets.remove(metadataEnd);
            if (needsCursorTerminator) {
                packets.add(metadataEnd, resultSetTerminator(metadata));
            }
        } else if (needsCursorTerminator) {
            MysqlSerializer serializer = MysqlSerializer.newInstance(adapter.getCapability());
            new MysqlResultSetEndPacket(new QueryState()).writeTo(serializer);
            packets.add(metadataEnd, serializer.toByteBuffer());
        }
        result.setQueryResultBufList(packets);
        if (isEofPacket(result.packet)) {
            result.setPacket(resultSetTerminator(result.packet));
        }
        result.setClientDeprecatedEofApplied(true);
    }

    private static boolean isErrorPacket(ByteBuffer packet) {
        return Byte.toUnsignedInt(packet.get(packet.position())) == 0xFF;
    }

    private static boolean isEofPacket(ByteBuffer packet) {
        return packet.remaining() <= 8 && Byte.toUnsignedInt(packet.get(packet.position())) == 0xFE;
    }

    private static ByteBuffer resultSetTerminator(ByteBuffer packet) {
        if (packet.remaining() != 5) {
            return packet;
        }
        ByteBuffer eof = packet.duplicate();
        MysqlProto.readInt1(eof);
        int warnings = MysqlProto.readInt2(eof);
        QueryState state = new QueryState();
        state.setOk(0, warnings, null);
        state.serverStatus = MysqlProto.readInt2(eof);
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        new MysqlResultSetEndPacket(state).writeTo(serializer);
        return serializer.toByteBuffer();
    }
}
