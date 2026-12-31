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

package org.apache.doris.qe.protocol;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.protocol.MysqlConnectProcessor;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

/**
 * Records the MySQL packets a set of commands produces and compares them with a golden file.
 *
 * <p>This is the safety net for the protocol-independent session work: the MySQL front end is being
 * pulled apart into a protocol adapter and a result sender, and nothing else in the tree asserts the
 * bytes that leave the server. A refactor that changes a sequence id, drops an EOF, or reorders a
 * column definition passes every other unit test and only shows up as a hung or confused client.
 *
 * <p>The statement set is deliberately limited to what a frontend can answer on its own. Anything
 * that needs a backend belongs in the regression suites, not here -- in particular a
 * {@code COM_STMT_EXECUTE} of a query, which
 * {@link org.apache.doris.qe.ConnectContext#supportHandleByFe()} always sends to one, so the
 * cursor-fetch packet boundaries live in {@code prepared_stmt_p0}.
 *
 * <p>What is covered:
 * <ul>
 *   <li>result sets a frontend computes: a literal, two columns, a session variable, a NULL, and an
 *       empty result set;</li>
 *   <li>the same result set with {@code CLIENT_DEPRECATE_EOF} negotiated off, which decides whether
 *       a result set ends in an EOF or an OK, and adds one after the column definitions;</li>
 *   <li>{@code SHOW VARIABLES} (both EOF flavors), {@code DESC} (two data rows), {@code SET},
 *       {@code USE}, {@code EXPLAIN}, {@code EXPLAIN PLAN PROCESS};</li>
 *   <li>errors: a syntax error, an unknown table, and an error followed by a healthy statement on
 *       the same connection;</li>
 *   <li>multi-statement requests with and without {@code CLIENT_MULTI_STATEMENTS}, which decides
 *       whether the intermediate result set gets a terminator at all, ending in a query, in a
 *       {@code SET} and in a {@code BEGIN};</li>
 *   <li>prepared statements: {@code COM_STMT_PREPARE} and {@code COM_STMT_EXECUTE} (both EOF
 *       flavors), parameters sent with the execution or uploaded before it by
 *       {@code COM_STMT_SEND_LONG_DATA}, and executions that fail;</li>
 *   <li>connection commands: {@code COM_FIELD_LIST}, {@code COM_STMT_CLOSE},
 *       {@code COM_SET_OPTION}, {@code COM_RESET_CONNECTION}, {@code COM_PING},
 *       {@code COM_INIT_DB}, {@code COM_STATISTICS}, an unknown command, and
 *       {@code COM_QUIT};</li>
 *   <li>every command of a session that has to set its password first, which may send only some of
 *       them.</li>
 * </ul>
 *
 * <p>Regenerate from the {@code fe} directory with:
 * {@code mvn test -pl fe-common,fe-core -am -Dtest=MysqlPacketGoldenTest
 * -Ddoris.protocol.golden.regenerate=true} -- {@code -am} is required, the reactor does not
 * resolve {@code ${revision}} without it.
 */
public class MysqlPacketGoldenTest extends TestWithFeService {
    private static final String GOLDEN_FILE = "mysql-packets.txt";
    private static final String DB_NAME = "protocol_golden_db";
    private static final String TABLE_NAME = "golden_tbl";

    // A client echoing the advertised set, which asks for CLIENT_MULTI_STATEMENTS: what Connector/J
    // with allowMultiQueries sends, since it masks the flags it asks for with the advertised ones.
    private static final int MULTI_STATEMENT_CLIENT = MysqlCapability.DEFAULT_CAPABILITY.getFlags();
    // The same client without CLIENT_MULTI_STATEMENTS (Connector/J without allowMultiQueries).
    private static final int MODERN_CLIENT =
            MULTI_STATEMENT_CLIENT & ~MysqlCapability.Flag.CLIENT_MULTI_STATEMENTS.getFlagBit();
    private static final int LEGACY_EOF_CLIENT =
            MODERN_CLIENT & ~MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit();

    // The id of the first statement that a connection prepares.
    private static final int FIRST_STATEMENT = Integer.MIN_VALUE;

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse(DB_NAME);
        createTable("create table " + TABLE_NAME + " (k1 int, k2 varchar(32)) duplicate key(k1)"
                + " distributed by hash(k1) buckets 1 properties('replication_num' = '1');");
    }

    @Test
    public void testMysqlPacketGolden() throws Exception {
        StringBuilder actual = new StringBuilder();
        for (GoldenCase goldenCase : cases()) {
            actual.append(render(goldenCase));
        }
        ProtocolGolden.verify(GOLDEN_FILE, actual.toString());
    }

    private List<GoldenCase> cases() {
        List<GoldenCase> cases = Lists.newArrayList();
        cases.add(new GoldenCase("select-literal", MODERN_CLIENT)
                .add(query("select 1")));
        cases.add(new GoldenCase("select-two-columns", MODERN_CLIENT)
                .add(query("select 1, 'a'")));
        cases.add(new GoldenCase("select-session-variable", MODERN_CLIENT)
                .add(query("select @@wait_timeout")));
        cases.add(new GoldenCase("select-null-literal", MODERN_CLIENT)
                .add(query("select null")));
        cases.add(new GoldenCase("select-empty-result", MODERN_CLIENT)
                .add(query("select k1 from " + TABLE_NAME + " where 1 = 0")));
        cases.add(new GoldenCase("select-literal-legacy-eof", LEGACY_EOF_CLIENT)
                .add(query("select 1")));
        cases.add(new GoldenCase("show-variables", MODERN_CLIENT)
                .add(query("show variables like 'wait_timeout'")));
        cases.add(new GoldenCase("show-variables-legacy-eof", LEGACY_EOF_CLIENT)
                .add(query("show variables like 'wait_timeout'")));
        // Two data rows: the only case here where the row stream is longer than one packet.
        cases.add(new GoldenCase("describe-table", MODERN_CLIENT)
                .add(query("desc " + TABLE_NAME)));
        cases.add(new GoldenCase("set-session-variable", MODERN_CLIENT)
                .add(query("set sql_select_limit = 100")));
        cases.add(new GoldenCase("use-database", MODERN_CLIENT)
                .add(query("use " + DB_NAME)));
        cases.add(new GoldenCase("explain-select", MODERN_CLIENT, MysqlPacketText.Fidelity.SUMMARY)
                .add(query("explain select 1")));
        // The rule names and plan shapes move with the planner, like the plan text above.
        cases.add(new GoldenCase("explain-plan-process", MODERN_CLIENT, MysqlPacketText.Fidelity.SUMMARY)
                .add(query("explain plan process select 1")));
        cases.add(new GoldenCase("syntax-error", MODERN_CLIENT, MysqlPacketText.Fidelity.SUMMARY)
                .add(query("select from")));
        cases.add(new GoldenCase("unknown-table", MODERN_CLIENT)
                .add(query("select * from no_such_table")));
        cases.add(new GoldenCase("error-then-next-command", MODERN_CLIENT)
                .add(query("select * from no_such_table"))
                .add(query("select 1")));
        cases.add(new GoldenCase("multi-statement-with-capability", MULTI_STATEMENT_CLIENT)
                .add(query("select 1; select 2")));
        cases.add(new GoldenCase("multi-statement-without-capability", MODERN_CLIENT)
                .add(query("select 1; select 2")));
        // The same two ways of finishing a request whose last statement is not a query.
        cases.add(new GoldenCase("multi-statement-with-capability-query-then-set", MULTI_STATEMENT_CLIENT)
                .add(query("select 1; set @a = 1")));
        cases.add(new GoldenCase("multi-statement-without-capability-query-then-set", MODERN_CLIENT)
                .add(query("select 1; set @a = 1")));
        // A later statement of the request fails. With the capability the client already got the
        // first statement's result; without it, the client gets only the ERR, numbered from where
        // the last flush left off -- nothing of this request had reached it yet.
        cases.add(new GoldenCase("multi-statement-with-capability-query-then-error", MULTI_STATEMENT_CLIENT)
                .add(query("select 1; select * from no_such_table")));
        cases.add(new GoldenCase("multi-statement-without-capability-query-then-error", MODERN_CLIENT)
                .add(query("select 1; select * from no_such_table")));
        // A transaction command used to reset the channel on its own; only the shape is kept, the
        // OK carries a label derived from the query id.
        cases.add(new GoldenCase("multi-statement-without-capability-query-then-begin", MODERN_CLIENT,
                MysqlPacketText.Fidelity.SUMMARY)
                .add(query("select 1; begin")));
        cases.add(new GoldenCase("com-field-list", MODERN_CLIENT)
                .add(fieldList(TABLE_NAME)));
        cases.add(new GoldenCase("com-stmt-prepare", MODERN_CLIENT)
                .add(prepare("select ?")));
        cases.add(new GoldenCase("com-stmt-prepare-legacy-eof", LEGACY_EOF_CLIENT)
                .add(prepare("select ?")));
        cases.add(new GoldenCase("com-stmt-execute", MODERN_CLIENT)
                .add(prepare("show databases like '" + DB_NAME + "'"))
                .add(execute("without parameters", "")));
        cases.add(new GoldenCase("com-stmt-execute-legacy-eof", LEGACY_EOF_CLIENT)
                .add(prepare("show databases like '" + DB_NAME + "'"))
                .add(execute("without parameters", "")));
        cases.add(executionsWithParameters());
        cases.add(new GoldenCase("com-stmt-execute-errors", MODERN_CLIENT)
                .add(execute("of an unknown statement", ""))
                .add(prepare("set @a = ?"))
                .add(execute("with a DATE of five bytes", "00 01 0a 00 05 e8 07 02 1d 00"))
                .add(execute("with a type that is not supported", "00 01 10 00 01 01"))
                .add(execute("with an INT", "00 01 03 00 2a 00 00 00"))
                .add(query("select @a")));
        cases.add(new GoldenCase("com-stmt-close", MODERN_CLIENT)
                .add(stmtClose(1)));
        cases.add(new GoldenCase("com-set-option", MODERN_CLIENT)
                .add(setOption(0)));
        cases.add(new GoldenCase("com-reset-connection", MODERN_CLIENT)
                .add(command("COM_RESET_CONNECTION", 0x1F, "")));
        cases.add(new GoldenCase("com-ping", MODERN_CLIENT)
                .add(command("COM_PING", 0x0E, "")));
        cases.add(new GoldenCase("com-init-db", MODERN_CLIENT)
                .add(command("COM_INIT_DB " + DB_NAME, 0x02, DB_NAME)));
        cases.add(new GoldenCase("com-statistics", MODERN_CLIENT)
                .add(command("COM_STATISTICS", 0x09, "")));
        cases.add(new GoldenCase("com-unknown", MODERN_CLIENT)
                .add(command("unknown command 0x2A", 0x2A, "")));
        cases.add(new GoldenCase("com-quit", MODERN_CLIENT)
                .add(command("COM_QUIT", 0x01, "")));
        cases.add(everyCommandOfASessionThatMustSetItsPassword());
        return cases;
    }

    // SET keeps the parameters in variables, so that the next request can read back what became of them.
    private static GoldenCase executionsWithParameters() {
        String[][] parameters = { // type, value
                {"03 00", "fe ff ff ff"}, // INT -2
                {"03 80", "fe ff ff ff"}, // unsigned INT 4294967294
                {"05 00", "00 00 00 00 00 00 f8 bf"}, // DOUBLE -1.5
                {"f6 00", "05 31 32 2e 33 30"}, // DECIMAL 12.30
                {"0a 00", "04 e8 07 02 1d"}, // DATE 2024-02-29
                {"0c 00", "0b e8 07 02 1d 0c 22 38 40 e2 01 00"}, // DATETIME 2024-02-29 12:34:56.123456
                {"0b 00", "08 01 01 00 00 00 01 02 03"}, // TIME -25:02:03
                {"fd 00", "06 e4 b8 ad e6 96 87"}, // string, the UTF-8 bytes of two Chinese characters
                {"fd 00", null}, // string NULL, the ninth parameter and so in the second byte of the NULL bitmap
                {"fc 00", "03 61 62 63"}}; // BLOB abc
        StringBuilder types = new StringBuilder();
        StringBuilder values = new StringBuilder();
        for (String[] parameter : parameters) {
            types.append(' ').append(parameter[0]);
            values.append(parameter[1] == null ? "" : " " + parameter[1]);
        }
        String readBack = "select @i, @u, @f, @n, @d, @dt, @t, @s, @z, @b";
        return new GoldenCase("com-stmt-execute-parameters", MODERN_CLIENT)
                .add(prepare("set @i = ?, @u = ?, @f = ?, @n = ?, @d = ?, @dt = ?, @t = ?, @s = ?, @z = ?, @b = ?"))
                .add(execute("with parameters", "00 01" + " 01" + types + values))
                .add(query(readBack))
                // The types of the first execution still hold. Now the first seven are NULL; the string and the BLOB
                // were uploaded, one of them in two pieces, and only the value between them is in the packet.
                .add(sendLongData(7, "6c 6f 6e 67"))
                .add(sendLongData(9, "64 65"))
                .add(sendLongData(9, "66"))
                .add(execute("with uploaded parameters", "7f 00" + " 00" + " 01 7a"))
                .add(query(readBack));
    }

    private static GoldenCase everyCommandOfASessionThatMustSetItsPassword() {
        // Which commands are refused is what counts here, not the text of the refusal.
        GoldenCase goldenCase = new GoldenCase("password-reset-required", MODERN_CLIENT,
                MysqlPacketText.Fidelity.SUMMARY);
        goldenCase.passwordResetRequired = true;
        for (int code = 0; code < 256; code++) {
            MysqlCommand command = MysqlCommand.fromCode(code);
            if (command == null) {
                continue;
            }
            // For a command that names a prepared statement, this names one that does not exist.
            String argument = "\u007f".repeat(64);
            if (command == MysqlCommand.COM_QUERY || command == MysqlCommand.COM_STMT_PREPARE) {
                argument = "select 'no password yet'";
            } else if (command == MysqlCommand.COM_CHANGE_USER) {
                // User, password, database, character set, plugin. Nobody changes to root, so no password is checked.
                argument = "root\0" + "\0" + "\0" + "\0\0" + "mysql_native_password\0";
            }
            goldenCase.add(command(command.name(), code, argument));
        }
        return goldenCase;
    }

    private String render(GoldenCase goldenCase) throws Exception {
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        ConnectContext ctx = newContext(channel, goldenCase.clientFlags);
        ctx.setPasswordResetRequired(goldenCase.passwordResetRequired);
        MysqlProtocolAdapter.of(ctx).setHandshakePacket(new MysqlHandshakePacket(1));
        MysqlConnectProcessor processor = new MysqlConnectProcessor(ctx);
        StringBuilder rendered = new StringBuilder();
        rendered.append("=== case ").append(goldenCase.name).append(" ===\n");
        rendered.append("client capability: ").append(describe(goldenCase.clientFlags)).append('\n');
        try {
            for (Command command : goldenCase.commands) {
                channel.clearOutbound();
                channel.queueRequest(command.payload);
                processor.processOnce();
                rendered.append("--> ").append(command.label).append('\n');
                rendered.append(MysqlPacketText.renderPackets(channel.getOutbound(), goldenCase.fidelity));
            }
        } finally {
            // Hand the thread back to the context TestWithFeService installed, so the helpers it
            // offers (create table, drop database) keep working after a case has run.
            connectContext.setThreadLocalInfo();
        }
        rendered.append('\n');
        return rendered.toString();
    }

    private ConnectContext newContext(RecordingMysqlChannel channel, int clientFlags) {
        MysqlProtocolAdapter protocol = new MysqlProtocolAdapter(channel);
        ConnectContext ctx = new ConnectContext(protocol);
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setRemoteIP("127.0.0.1");
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setDatabase(DB_NAME);
        ctx.setStatementContext(new StatementContext());
        // Replay what MysqlProto.negotiate() derives from the client's capability flags: the
        // effective capability is the intersection with the server's, and the two channel flags are
        // set from it. Everything the golden records downstream depends on this.
        MysqlCapability clientCapability = new MysqlCapability(clientFlags);
        MysqlCapability capability = new MysqlCapability(
                protocol.getServerCapability().getFlags() & clientCapability.getFlags());
        protocol.setCapability(capability);
        if (capability.isDeprecatedEOF()) {
            channel.setClientDeprecatedEOF();
        }
        if (clientCapability.isClientMultiStatements()) {
            channel.setClientMultiStatements();
        }
        channel.getSerializer().setCapability(capability);
        ctx.setThreadLocalInfo();
        return ctx;
    }

    private static String describe(int clientFlags) {
        MysqlCapability capability = new MysqlCapability(clientFlags);
        return "deprecate_eof=" + capability.isDeprecatedEOF()
                + " multi_statements=" + capability.isClientMultiStatements();
    }

    private static Command query(String sql) {
        return command("COM_QUERY " + sql, 0x03, sql);
    }

    private static Command fieldList(String table) {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        payload.write(0x04);
        byte[] tableBytes = table.getBytes(StandardCharsets.UTF_8);
        payload.write(tableBytes, 0, tableBytes.length);
        payload.write(0);
        return new Command("COM_FIELD_LIST " + table, payload.toByteArray());
    }

    private static Command prepare(String sql) {
        return command("COM_STMT_PREPARE " + sql, 0x16, sql);
    }

    // Runs the first statement of the connection, without a cursor and once. The parameters are the rest of the packet:
    // the NULL bitmap, whether the types follow, the types, and the values that are not NULL.
    private static Command execute(String label, String parameters) {
        byte[] bytes = HexFormat.ofDelimiter(" ").parseHex(parameters);
        ByteBuffer payload = ByteBuffer.allocate(10 + bytes.length).order(ByteOrder.LITTLE_ENDIAN);
        payload.put((byte) 0x17).putInt(FIRST_STATEMENT).put((byte) 0).putInt(1).put(bytes);
        return new Command("COM_STMT_EXECUTE " + label, payload.array());
    }

    private static Command sendLongData(int parameter, String data) {
        byte[] bytes = HexFormat.ofDelimiter(" ").parseHex(data);
        ByteBuffer payload = ByteBuffer.allocate(7 + bytes.length).order(ByteOrder.LITTLE_ENDIAN);
        payload.put((byte) 0x18).putInt(FIRST_STATEMENT).putShort((short) parameter).put(bytes);
        return new Command("COM_STMT_SEND_LONG_DATA for parameter " + parameter, payload.array());
    }

    private static Command stmtClose(int stmtId) {
        ByteBuffer payload = ByteBuffer.allocate(5).order(ByteOrder.LITTLE_ENDIAN);
        payload.put((byte) 0x19);
        payload.putInt(stmtId);
        return new Command("COM_STMT_CLOSE " + stmtId, payload.array());
    }

    private static Command setOption(int option) {
        ByteBuffer payload = ByteBuffer.allocate(3).order(ByteOrder.LITTLE_ENDIAN);
        payload.put((byte) 0x1B);
        payload.putShort((short) option);
        return new Command("COM_SET_OPTION " + option, payload.array());
    }

    private static Command command(String label, int commandCode, String argument) {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        payload.write(commandCode);
        byte[] argumentBytes = argument.getBytes(StandardCharsets.UTF_8);
        payload.write(argumentBytes, 0, argumentBytes.length);
        return new Command(label, payload.toByteArray());
    }

    private static class Command {
        private final String label;
        private final byte[] payload;

        Command(String label, byte[] payload) {
            this.label = label;
            this.payload = payload;
        }
    }

    private static class GoldenCase {
        private final String name;
        private final int clientFlags;
        private final MysqlPacketText.Fidelity fidelity;
        private final List<Command> commands = Lists.newArrayList();
        private boolean passwordResetRequired;

        GoldenCase(String name, int clientFlags) {
            this(name, clientFlags, MysqlPacketText.Fidelity.BYTES);
        }

        GoldenCase(String name, int clientFlags, MysqlPacketText.Fidelity fidelity) {
            this.name = name;
            this.clientFlags = clientFlags;
            this.fidelity = fidelity;
        }

        GoldenCase add(Command command) {
            commands.add(command);
            return this;
        }
    }
}
