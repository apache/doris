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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

class MysqlDollarQuoteProbeTest {
    private static final String VERSION = "select @@version_comment limit 1";
    private static final String PROBE = "select $$";
    private static final Map<String, String> CLI = client("8.4.13");

    private static Map<String, String> client(String version) {
        return Map.of("program_name", "mysql", "_client_name", "libmysql", "_client_version", version);
    }

    @Test
    void fingerprints() {
        for (String version : List.of("8.1.0", "8.4.13", "8.4.13-0ubuntu0.26.04.1", "8.4.4-4",
                "9.0.1", "9.7.0", "10.0.0")) {
            Assertions.assertTrue(MysqlDollarQuoteProbe.isProbingClient(client(version)), version);
        }
        for (String version : List.of("8.0.45", "5.7.44", "", "9", ".1", "8.", "8..1", "8.a", "9.1x",
                "-9.1", "8.4.", "9.4-", "9".repeat(100) + ".1", "9." + "9".repeat(100))) {
            Assertions.assertFalse(MysqlDollarQuoteProbe.isProbingClient(client(version)), version);
        }
        for (Map<String, String> attrs : List.of(Map.<String, String>of(), Map.of("program_name", "mysql"),
                Map.of("_client_name", "libmysql", "_client_version", "8.4"),
                Map.of("program_name", "mysql", "_client_version", "8.4"),
                Map.of("program_name", "mysql", "_client_name", "libmysql"),
                Map.of("program_name", "mysql", "_client_name", "MySQL Connector/J", "_client_version", "8.4.0"),
                Map.of("program_name", "mysql", "_client_name", "libmariadb", "_client_version", "10.6"),
                Map.of("program_name", "application", "_client_name", "libmysql", "_client_version", "8.4"))) {
            Assertions.assertFalse(MysqlDollarQuoteProbe.isProbingClient(attrs), attrs.toString());
        }
    }

    private static ByteBuffer payload(String text) {
        byte[] bytes = text.getBytes(StandardCharsets.US_ASCII);
        ByteBuffer parent = ByteBuffer.allocate(bytes.length + 8);
        parent.position(4);
        ByteBuffer slice = parent.slice();
        slice.position(2);
        slice.put(bytes).flip().position(2);
        return slice;
    }

    private static boolean send(MysqlDollarQuoteProbe probe, String sql) {
        ByteBuffer payload = payload(sql);
        boolean result = probe.consume(MysqlCommand.COM_QUERY, payload, CLI, false);
        Assertions.assertEquals(2, payload.position());
        return result;
    }

    @Test
    void requiresExactBytesAtBothSteps() {
        for (String invalid : List.of(VERSION + " ", VERSION + ";", VERSION + "\0", VERSION + "/*comment*/",
                VERSION + ";select 1", " " + VERSION, "SELECT @@version_comment limit 1")) {
            MysqlDollarQuoteProbe probe = new MysqlDollarQuoteProbe();
            Assertions.assertFalse(send(probe, invalid));
            Assertions.assertFalse(send(probe, PROBE), invalid);
        }
        for (String invalid : List.of("select $$ ", "select $$;", "select $$\0", "select $$/*comment*/",
                "select $$;select 1", "SELECT $$", " select $$", "/*mysql*/ select $$", "select $$ FROM t")) {
            MysqlDollarQuoteProbe probe = new MysqlDollarQuoteProbe();
            Assertions.assertFalse(send(probe, VERSION));
            Assertions.assertFalse(send(probe, invalid), invalid);
            Assertions.assertFalse(send(probe, PROBE));
        }
    }

    @Test
    void onlyAnAdjacentBannerArmsTheProbe() {
        MysqlDollarQuoteProbe probe = new MysqlDollarQuoteProbe();
        Assertions.assertFalse(send(probe, VERSION));
        Assertions.assertFalse(send(probe, VERSION));
        Assertions.assertTrue(send(probe, PROBE));
        assertClosed(probe);

        probe = new MysqlDollarQuoteProbe();
        Assertions.assertFalse(send(probe, VERSION));
        Assertions.assertFalse(send(probe, "SET @a=1"));
        Assertions.assertFalse(send(probe, PROBE));
        assertClosed(probe);
    }

    @Test
    void startupCommandsAllowANewBanner() {
        for (String sql : List.of("show databases", "show tables", "SET NAMES utf8mb4", "SET @a=1;",
                " \tsEt  @init_command = 1; \r\n", "SET SESSION query_timeout = 1", "set @@session.autocommit=1",
                "SET SQL_SAFE_UPDATES=1,SQL_SELECT_LIMIT=1000,MAX_JOIN_SIZE=1000000", "SET time_zone = '+08:00'",
                "SET NAMES 'utf8mb4'", "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci", "SET CHARSET utf8mb4",
                "SET NAMES \"utf8mb4\" COLLATE 'utf8mb4_bin'", "SET CHAR SET 'utf8mb4'",
                "use db", "  UsE \t db; ", "USE internal.information_schema", "USE `catalog`.`db`")) {
            MysqlDollarQuoteProbe probe = new MysqlDollarQuoteProbe();
            Assertions.assertFalse(send(probe, sql));
            Assertions.assertFalse(send(probe, VERSION));
            Assertions.assertFalse(send(probe, sql));
            Assertions.assertFalse(send(probe, VERSION));
            Assertions.assertTrue(send(probe, PROBE), sql);
        }
        for (MysqlCommand command : List.of(MysqlCommand.COM_INIT_DB, MysqlCommand.COM_FIELD_LIST)) {
            MysqlDollarQuoteProbe probe = new MysqlDollarQuoteProbe();
            Assertions.assertFalse(probe.consume(command, payload("db"), CLI, false));
            Assertions.assertFalse(send(probe, VERSION));
            Assertions.assertFalse(probe.consume(command, payload("db"), CLI, false));
            Assertions.assertFalse(send(probe, VERSION));
            Assertions.assertTrue(send(probe, PROBE));
        }
    }

    @Test
    void ordinarySqlPermanentlyClosesTheWindow() {
        for (String sql : List.of("SELECT 1", PROBE, "SHOW DATABASES", "show tables;", "SET GLOBAL a=1",
                "set @@GLOBAL.a=1", "SET PASSWORD = 'x'", "SET PROPERTY 'k' = 'v'", "SET TRANSACTION READ ONLY",
                "SET @a=1, GLOBAL x=2", "SET @a=1, PASSWORD='x'", "SET @a=1; SELECT 1", "SET @a=1;;",
                "SET @a=';'", "SETTING a=1", "SET", "SET  ;", "SET NAMES", "SET @a=", "SET @a=1\0",
                "SET @a=1 /*x*/", "SET @a=1 -- x", "SET @a=1 # comment", "/*x*/ SET @a=1",
                "SET NAMES 'utf8mb4'; SELECT 1", "SET NAMES utf8mb4 COLLATE", "SET CHARSET utf8mb4, GLOBAL x=2",
                "USE catalog.", "USE a.b.c", "USE a.b; SELECT 1",
                "USER db", "USE ;", "USE db; SELECT 1", "USE db\0", "use db -- comment", "USE db extra")) {
            MysqlDollarQuoteProbe probe = new MysqlDollarQuoteProbe();
            Assertions.assertFalse(send(probe, sql), sql);
            Assertions.assertFalse(send(probe, VERSION));
            Assertions.assertFalse(send(probe, PROBE), sql);
        }
    }

    @Test
    void otherCommandsAndIneligibleConnectionsPermanentlyCloseTheWindow() {
        for (boolean afterBanner : List.of(false, true)) {
            for (MysqlCommand command : new MysqlCommand[] {MysqlCommand.COM_PING, MysqlCommand.COM_STMT_PREPARE,
                    MysqlCommand.COM_CHANGE_USER, MysqlCommand.COM_RESET_CONNECTION, null}) {
                MysqlDollarQuoteProbe probe = new MysqlDollarQuoteProbe();
                if (afterBanner) {
                    Assertions.assertFalse(send(probe, VERSION));
                }
                Assertions.assertFalse(probe.consume(command, payload(PROBE), CLI, false));
                assertClosed(probe);
            }
            for (boolean proxy : List.of(false, true)) {
                MysqlDollarQuoteProbe probe = new MysqlDollarQuoteProbe();
                if (afterBanner) {
                    Assertions.assertFalse(send(probe, VERSION));
                }
                Assertions.assertFalse(probe.consume(MysqlCommand.COM_QUERY, payload(afterBanner ? PROBE : VERSION),
                        proxy ? CLI : client("8.0.45"), proxy));
                assertClosed(probe);
            }
        }
    }

    private static void assertClosed(MysqlDollarQuoteProbe probe) {
        Assertions.assertFalse(send(probe, VERSION));
        Assertions.assertFalse(send(probe, PROBE));
    }
}
