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

package org.apache.doris.mysql;

import org.apache.doris.qe.protocol.ClientRequest;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

public class MysqlCommandTest {
    // Users read these in the Command column of SHOW PROCESSLIST and in CommandType of the audit log.
    private static final Map<Integer, String> TEXTS = Map.ofEntries(
            Map.entry(0, "Sleep"),
            Map.entry(1, "Quit"),
            Map.entry(2, "Init DB"),
            Map.entry(3, "Query"),
            Map.entry(4, "Field List"),
            Map.entry(5, "Create DB"),
            Map.entry(6, "Drop Db"),
            Map.entry(7, "Refresh"),
            Map.entry(8, "Shutdown"),
            Map.entry(9, "Statistics"),
            Map.entry(10, "Processlist"),
            Map.entry(11, "Connect"),
            Map.entry(12, "Kill"),
            Map.entry(13, "Debug"),
            Map.entry(14, "Ping"),
            Map.entry(15, "Time"),
            Map.entry(16, "DELETE_INSERT"),
            Map.entry(17, "Change user"),
            Map.entry(22, "COM_STMT_PREPARE"),
            Map.entry(23, "COM_STMT_EXECUTE"),
            Map.entry(24, "COM_STMT_SEND_LONG_DATA"),
            Map.entry(25, "COM_STMT_CLOSE"),
            Map.entry(26, "COM_STMT_RESET"),
            Map.entry(27, "COM_SET_OPTION"),
            Map.entry(28, "COM_STMT_FETCH"),
            Map.entry(29, "COM_DAEMON"),
            Map.entry(31, "COM_RESET_CONNECTION"));

    private static final Map<MysqlCommand, ClientRequest.Kind> KINDS = Map.of(
            MysqlCommand.COM_SLEEP, ClientRequest.Kind.IDLE,
            MysqlCommand.COM_QUERY, ClientRequest.Kind.QUERY,
            MysqlCommand.COM_STMT_PREPARE, ClientRequest.Kind.PREPARE,
            MysqlCommand.COM_STMT_EXECUTE, ClientRequest.Kind.EXECUTE);

    @Test
    public void testFromCode() {
        MysqlCommand command;

        command = MysqlCommand.fromCode(3);
        Assertions.assertEquals(command, MysqlCommand.COM_QUERY);

        command = MysqlCommand.fromCode(32);
        Assertions.assertNull(command);
    }

    @Test
    public void testToString() {
        for (int code = 0; code < 256; code++) {
            MysqlCommand command = MysqlCommand.fromCode(code);
            Assertions.assertEquals(TEXTS.get(code), command == null ? null : command.toString(), "code " + code);
        }
        Assertions.assertEquals(TEXTS.size(), MysqlCommand.values().length);
    }

    @Test
    public void testKind() {
        for (MysqlCommand command : MysqlCommand.values()) {
            Assertions.assertEquals(KINDS.getOrDefault(command, ClientRequest.Kind.OTHER), command.kind(),
                    command.name());
        }
    }

    // The requests every protocol shares read the same as the MySQL commands for them.
    @Test
    public void testRequestsWithoutAMysqlCommand() {
        Assertions.assertEquals(ClientRequest.Kind.IDLE, ClientRequest.IDLE.kind());
        Assertions.assertEquals(MysqlCommand.COM_SLEEP.toString(), ClientRequest.IDLE.toString());
        Assertions.assertEquals(ClientRequest.Kind.QUERY, ClientRequest.QUERY.kind());
        Assertions.assertEquals(MysqlCommand.COM_QUERY.toString(), ClientRequest.QUERY.toString());
    }
}
