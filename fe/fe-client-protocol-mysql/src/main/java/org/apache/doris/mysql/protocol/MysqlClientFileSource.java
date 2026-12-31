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

import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.qe.protocol.ClientFileSource;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * The local files of a MySQL client that negotiated CLIENT_LOCAL_FILES. The server answers the statement with a packet
 * that names the file, and the client sends the content in packets of its own.
 */
class MysqlClientFileSource implements ClientFileSource {
    private final MysqlChannel channel;

    MysqlClientFileSource(MysqlChannel channel) {
        this.channel = channel;
    }

    @Override
    public void request(String path) throws IOException {
        MysqlSerializer serializer = channel.getSerializer();
        serializer.reset();
        serializer.writeByte((byte) 0xfb);
        serializer.writeEofString(path);
        channel.sendAndFlush(serializer.toByteBuffer());
    }

    @Override
    public ByteBuffer next() throws IOException {
        ByteBuffer packet = channel.fetchOnePacket();
        // MySql client will send an empty packet when eof
        return packet == null || packet.limit() == 0 ? null : packet;
    }
}
