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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Status;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.qe.CommonResultSet;
import org.apache.doris.qe.CommonResultSet.CommonResultSetMetaData;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.qe.protocol.RecordingMysqlChannel.RecordedPacket;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The packets a MysqlResultSender writes for a result set, a prepared statement and a raw row.
 * The end-to-end packet sequences of whole commands are in MysqlPacketGoldenTest; this checks
 * the encoding of the pieces.
 */
public class MysqlResultSenderTest {
    private boolean savedRunningUnitTest;

    @BeforeEach
    public void setUp() {
        savedRunningUnitTest = FeConstants.runningUnitTest;
        // ConnectContext.init() registers the session with Env unless running as a unit test.
        FeConstants.runningUnitTest = true;
    }

    @AfterEach
    public void tearDown() {
        FeConstants.runningUnitTest = savedRunningUnitTest;
    }

    @Test
    public void testTextRowsEncodeNullAndLengthEncodedStrings() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        List<Column> columns = Lists.newArrayList(
                new Column("c1", PrimitiveType.VARCHAR), new Column("c2", PrimitiveType.VARCHAR));
        List<List<String>> rows = Lists.newArrayList();
        rows.add(Lists.newArrayList(null, "row1"));
        rows.add(Lists.newArrayList("1234", "row2"));
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), rows);

        ctx.getResultSender().sendResultSet(resultSet, null, false);

        // column count, two column definitions, no terminator (CLIENT_DEPRECATE_EOF), two rows
        List<byte[]> packets = payloads(channel);
        Assertions.assertEquals(5, packets.size());
        Assertions.assertArrayEquals(new byte[] {2}, packets.get(0));
        Assertions.assertArrayEquals(new byte[] {-5, 4, 114, 111, 119, 49}, packets.get(3));
        Assertions.assertArrayEquals(new byte[] {4, 49, 50, 51, 52, 4, 114, 111, 119, 50}, packets.get(4));
    }

    @Test
    public void testBinaryRowsEncodeIntegersAndDatetimes() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        List<Column> columns = Lists.newArrayList(
                new Column("col1", PrimitiveType.BIGINT), new Column("col2", PrimitiveType.DATETIMEV2));
        List<List<String>> rows = Lists.newArrayList();
        rows.add(Lists.newArrayList(null, "2025-01-01 01:02:03"));
        rows.add(Lists.newArrayList("1234", "2025-01-01 01:02:03.123456"));
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), rows);

        ctx.getResultSender().sendResultSet(resultSet, null, true);

        List<byte[]> packets = payloads(channel);
        Assertions.assertEquals(5, packets.size());
        // header byte, null bitmap (first column null), 7-byte datetime without microseconds
        Assertions.assertArrayEquals(new byte[] {0, 4, 7, -23, 7, 1, 1, 1, 2, 3}, packets.get(3));
        // header byte, empty null bitmap, int8, 11-byte datetime with microseconds
        Assertions.assertArrayEquals(new byte[] {0, 0, -46, 4, 0, 0, 0, 0, 0, 0, 11, -23, 7, 1, 1, 1, 2, 3,
                64, -30, 1, 0}, packets.get(4));
    }

    @Test
    public void testBinaryTimestampNsIsSentAsText() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        String value = "2025-01-01 01:02:03.123456789";
        List<List<String>> rows = Lists.newArrayList();
        rows.add(Lists.newArrayList(value));
        ResultSet resultSet = new CommonResultSet(
                new CommonResultSetMetaData(Lists.newArrayList(
                        new Column("timestamp_ns", ScalarType.createTimeStampNsType()))),
                rows);

        ctx.getResultSender().sendResultSet(resultSet, null, true);

        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        byte[] expected = new byte[valueBytes.length + 3];
        expected[2] = (byte) valueBytes.length;
        System.arraycopy(valueBytes, 0, expected, 3, valueBytes.length);
        List<byte[]> packets = payloads(channel);
        Assertions.assertArrayEquals(expected, packets.get(packets.size() - 1));
    }

    @Test
    public void testBinaryBooleanAcceptsBothSpellings() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        List<List<String>> rows = Lists.newArrayList();
        rows.add(Lists.newArrayList("false"));
        rows.add(Lists.newArrayList("1"));
        ResultSet resultSet = new CommonResultSet(
                new CommonResultSetMetaData(Lists.newArrayList(new Column("col1", PrimitiveType.BOOLEAN))),
                rows);

        ctx.getResultSender().sendResultSet(resultSet, null, true);

        List<byte[]> packets = payloads(channel);
        Assertions.assertArrayEquals(new byte[] {0, 0, 0}, packets.get(packets.size() - 2));
        Assertions.assertArrayEquals(new byte[] {0, 0, 1}, packets.get(packets.size() - 1));
    }

    @Test
    public void testCursorFetchMetadataHasNoExtraTerminator() throws IOException {
        for (String version : new String[] {"8.0.27", "8.4.0", "9.4.0", "9.7.0"}) {
            Assertions.assertEquals(2, sendEmptyResultSet(true, "MySQL Connector/J", version).size());
        }
        Assertions.assertEquals(2, sendEmptyResultSet(true, Collections.emptyMap(), true).size());
        Assertions.assertEquals(2, sendEmptyResultSet(false, "MySQL Connector/J", "8.2.0").size());
        List<byte[]> legacyEofPackets = sendEmptyResultSet(true, "MySQL Connector/J", "8.2.0", false);
        Assertions.assertEquals(3, legacyEofPackets.size());
        Assertions.assertEquals(5, legacyEofPackets.get(2).length);
    }

    @Test
    public void testOlderFeKeepsLegacyCursorMetadataFraming() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        TMasterOpRequest request = new TMasterOpRequest();
        request.setClientDeprecatedEOF(true);
        request.setCursorFetchRequested(true);
        MysqlProtocolAdapter.of(ctx).restoreFromForwardRequest(ctx, request);
        ctx.setConnectAttributes(ImmutableMap.of(
                "_client_name", "MySQL Connector/J", "_client_version", "8.0.27"));
        ctx.getResultSender().sendResultSet(new CommonResultSet(
                new CommonResultSetMetaData(Collections.singletonList(new Column("c", PrimitiveType.INT))),
                Collections.emptyList()), null, true);
        List<byte[]> packets = payloads(channel);
        Assertions.assertEquals(3, packets.size());
        Assertions.assertEquals(0xFE, Byte.toUnsignedInt(packets.get(2)[0]));
    }

    @Test
    public void testPrepareMetadataTerminatorsFollowNegotiatedCapability() throws IOException {
        Assertions.assertEquals(3, sendPrepareMetadata(false).size());
        Assertions.assertEquals(2, sendPrepareMetadata(true).size());
    }

    @Test
    public void testPrepareResponseIsFlushedWithItsLastPacket() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);

        MysqlProtocolAdapter.of(ctx).resultSender(ctx).sendStmtPrepareOK(
                7, Collections.singletonList("p"), Collections.emptyList());

        List<RecordedPacket> packets = channel.getOutbound();
        // statement id 7, one parameter, no columns
        Assertions.assertArrayEquals(new byte[] {0, 7, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1}, packets.get(0).getPayload());
        Assertions.assertTrue(packets.get(packets.size() - 1).isFlushed());
    }

    @Test
    public void testBackendRowsAreWrittenAsIs() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        ctx.setStatementContext(new StatementContext());

        ctx.getResultSender().sendFields(Lists.newArrayList("k1"), null, Lists.newArrayList(Type.INT));
        ctx.getResultSender().sendRow(ByteBuffer.wrap(new byte[] {1, 49}));

        List<byte[]> packets = payloads(channel);
        // column count, one column definition, the row untouched
        Assertions.assertEquals(3, packets.size());
        Assertions.assertArrayEquals(new byte[] {1}, packets.get(0));
        Assertions.assertArrayEquals(new byte[] {1, 49}, packets.get(2));
    }

    @Test
    public void testFieldListHasNoColumnCount() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        List<Column> columns = Lists.newArrayList(
                new Column("k1", PrimitiveType.INT), new Column("k2", PrimitiveType.VARCHAR));

        MysqlProtocolAdapter.of(ctx).resultSender(ctx).sendFieldList("db1", "tbl1", columns);

        Assertions.assertEquals(2, channel.getOutbound().size());
    }

    @Test
    public void testFieldListReportsDeclaredNullability() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        Column required = new Column("id", PrimitiveType.INT);
        required.setIsAllowNull(false);
        Column optional = new Column("name", PrimitiveType.VARCHAR);
        optional.setIsAllowNull(true);

        // COM_FIELD_LIST is fed the display schema, so its ColumnDefinition41 packets must carry the
        // NOT_NULL flag for a source-required column (mysql_list_fields / MySQL clients read it).
        MysqlProtocolAdapter.of(ctx).resultSender(ctx)
                .sendFieldList("db1", "tbl1", Lists.newArrayList(required, optional));

        List<byte[]> packets = payloads(channel);
        Assertions.assertEquals(2, packets.size());
        Assertions.assertEquals(1, fieldFlags(packets.get(0)) & 1);
        Assertions.assertEquals(0, fieldFlags(packets.get(1)) & 1);
    }

    @Test
    public void testPrepareMetadataKeepsOuterJoinOutputNullable() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        Column required = new Column("id", PrimitiveType.INT);
        required.setIsAllowNull(false);
        TableIf table = Mockito.mock(TableIf.class);
        Mockito.when(table.getName()).thenReturn("r");
        // The nullable side of an outer join: the output slot is nullable while the original column (which
        // the prepare metadata packet describes) is NOT NULL.
        SlotReference output = SlotReference.fromColumn(new ExprId(1), table, required, Lists.newArrayList("r"))
                .withNullable(true);

        MysqlProtocolAdapter.of(ctx).resultSender(ctx)
                .sendStmtPrepareOK(1, Lists.newArrayList(), Lists.newArrayList(output));

        List<byte[]> packets = payloads(channel);
        Assertions.assertEquals(2, packets.size()); // prepare OK + one column definition
        Assertions.assertEquals(0, fieldFlags(packets.get(1)) & 1);
    }

    @Test
    public void testPrepareMetadataPreservesColumnAliases() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        Column column = new Column("id", PrimitiveType.INT);
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        Mockito.when(database.getFullName()).thenReturn("db1");
        TableIf table = Mockito.mock(TableIf.class);
        Mockito.when(table.getName()).thenReturn("tbl1");
        Mockito.when(table.getDatabase()).thenReturn(database);
        SlotReference output = SlotReference.fromColumn(new ExprId(1), table, column, Lists.newArrayList("tbl1"));

        MysqlProtocolAdapter.of(ctx).resultSender(ctx).sendStmtPrepareOK(1, Collections.emptyList(),
                Lists.newArrayList(new Alias(new ExprId(2), output, "first_alias").toSlot(), output,
                        new Alias(new ExprId(3), new IntegerLiteral(1), "expr_alias").toSlot(),
                        new Alias(new ExprId(4), output, "second_alias").toSlot()));

        List<byte[]> packets = payloads(channel);
        Assertions.assertEquals(5, packets.size()); // prepare OK + four column definitions
        Assertions.assertEquals(4, packets.get(0)[5]); // num_columns
        assertFieldNames(packets.get(1), "def", "db1", "tbl1", "tbl1", "first_alias", "id");
        assertFieldNames(packets.get(2), "def", "db1", "tbl1", "tbl1", "id", "id");
        assertFieldNames(packets.get(3), "def", "", "", "", "expr_alias");
        assertFieldNames(packets.get(4), "def", "db1", "tbl1", "tbl1", "second_alias", "id");
    }

    @Test
    public void testPrepareMetadataKeepsTableNameConsistent() throws IOException {
        RecordingMysqlChannel channel = newChannel(true);
        ConnectContext ctx = newContext(channel);
        Column column = new Column("id", PrimitiveType.INT);
        TableIf table = Mockito.mock(TableIf.class);
        // Simulate a table rename between successive reads after the planner releases its lock.
        Mockito.when(table.getName()).thenReturn("tbl1", "renamed_tbl");
        SlotReference output = SlotReference.fromColumn(new ExprId(1), table, column, Lists.newArrayList("tbl1"));

        MysqlProtocolAdapter.of(ctx).resultSender(ctx)
                .sendStmtPrepareOK(1, Collections.emptyList(), Collections.singletonList(output));

        List<byte[]> packets = payloads(channel);
        Assertions.assertEquals(2, packets.size());
        assertFieldNames(packets.get(1), "def", "", "tbl1", "tbl1", "id", "id");
        Mockito.verify(table).getName();
    }

    private static void assertFieldNames(byte[] payload, String... names) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        for (String name : names) {
            Assertions.assertEquals(name, new String(MysqlProto.readLenEncodedString(buffer), StandardCharsets.UTF_8));
        }
    }

    /** The 2-byte flags of a ColumnDefinition41 packet; all fixtures here use one-byte length-encoded names. */
    private static int fieldFlags(byte[] payload) {
        int off = 0;
        for (int i = 0; i < 6; i++) { // catalog, schema, table, org_table, name, org_name
            off += 1 + (payload[off] & 0xFF);
        }
        Assertions.assertEquals(0x0c, payload[off++] & 0xFF);
        off += 2 + 4 + 1; // charset, column length, column type
        return (payload[off] & 0xFF) | ((payload[off + 1] & 0xFF) << 8);
    }

    @Test
    public void testResetClearsTheChannel() {
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));

        ctx.getResultSender().reset();

        Mockito.verify(channel).reset();
    }

    private List<byte[]> sendPrepareMetadata(boolean clientDeprecatedEof) throws IOException {
        RecordingMysqlChannel channel = newChannel(clientDeprecatedEof);
        ConnectContext ctx = newContext(channel);

        MysqlProtocolAdapter.of(ctx).resultSender(ctx).sendStmtPrepareOK(
                1, Collections.singletonList("p"), Collections.emptyList());
        return payloads(channel);
    }

    @Test
    public void testCancelledIntermediateStatementSendsOneError() throws IOException {
        RecordingMysqlChannel channel = newChannel(false);
        channel.setClientMultiStatements();
        ConnectContext ctx = newContext(channel);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.getPendingCancelReason())
                .thenReturn(new Status(TStatusCode.CANCELLED, "cancelled after last batch"));
        MysqlProtocolAdapter adapter = MysqlProtocolAdapter.of(ctx);
        ctx.getState().setEof();
        adapter.finishStatement(ctx, executor, 0, 2);
        Assertions.assertEquals(MysqlStateType.ERR, ctx.getState().getStateType());
        // executeQuery stops on ERR, but processOnce still finalizes the command.
        adapter.finishCommand(ctx, executor);
        Assertions.assertEquals(1, payloads(channel).size());
        Assertions.assertEquals(0xff, payloads(channel).get(0)[0] & 0xff);
        ctx.getState().reset();
        adapter.beforeStatement(ctx);
        adapter.finishCommand(ctx, null);
        Assertions.assertEquals(2, payloads(channel).size());
        Assertions.assertEquals(0, payloads(channel).get(1)[0] & 0xff);
        Assertions.assertFalse(ctx.isKilled());
    }

    @Test
    public void testCancelledLastBatchCannotFinishSuccessfully() throws IOException {
        RecordingMysqlChannel channel = newChannel(false);
        ConnectContext ctx = newContext(channel);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.getPendingCancelReason())
                .thenReturn(new Status(TStatusCode.CANCELLED, "cancelled during last batch"));
        ctx.getState().setEof();
        MysqlProtocolAdapter.of(ctx).finishCommand(ctx, executor);
        Assertions.assertEquals(MysqlStateType.ERR, ctx.getState().getStateType());
        Assertions.assertEquals(0xff, payloads(channel).get(0)[0] & 0xff);
        Assertions.assertFalse(ctx.isKilled());

        // A subsequent command on the same channel has no old executor's cancellation.
        ctx.getState().reset();
        MysqlProtocolAdapter.of(ctx).finishCommand(ctx, null);
        Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
        Assertions.assertEquals(0, payloads(channel).get(1)[0] & 0xff);
    }

    @Test
    public void testLateCancellationDoesNotRewriteOkOrNoop() throws IOException {
        RecordingMysqlChannel channel = newChannel(false);
        ConnectContext ctx = newContext(channel);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.getPendingCancelReason())
                .thenReturn(new Status(TStatusCode.CANCELLED, "late cancellation"));
        // An INSERT may already have committed; cancellation must not turn its OK into an error.
        MysqlProtocolAdapter.of(ctx).finishCommand(ctx, executor);
        Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
        Assertions.assertEquals(0, payloads(channel).get(0)[0] & 0xff);
        // PREPARE has already sent its response and asks finishCommand not to send another.
        ctx.getState().setNoop();
        MysqlProtocolAdapter.of(ctx).finishCommand(ctx, executor);
        Assertions.assertEquals(MysqlStateType.NOOP, ctx.getState().getStateType());
        Assertions.assertEquals(1, payloads(channel).size());
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested, String clientName,
            String clientVersion) throws IOException {
        return sendEmptyResultSet(cursorFetchRequested, clientName, clientVersion, true);
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested, String clientName,
            String clientVersion, boolean clientDeprecatedEof) throws IOException {
        return sendEmptyResultSet(cursorFetchRequested, ImmutableMap.of(
                "_client_name", clientName, "_client_version", clientVersion), clientDeprecatedEof);
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested,
            Map<String, String> connectAttributes, boolean clientDeprecatedEof) throws IOException {
        RecordingMysqlChannel channel = newChannel(clientDeprecatedEof);
        ConnectContext ctx = newContext(channel);
        ctx.setConnectAttributes(connectAttributes);
        MysqlProtocolAdapter.of(ctx).setCursorFetchRequested(cursorFetchRequested);

        List<Column> columns = Collections.singletonList(new Column("c", PrimitiveType.INT));
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), Collections.emptyList());
        ctx.getResultSender().sendResultSet(resultSet, null, true);
        return payloads(channel);
    }

    private static RecordingMysqlChannel newChannel(boolean clientDeprecatedEof) {
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        if (clientDeprecatedEof) {
            channel.setClientDeprecatedEOF();
        }
        return channel;
    }

    private static ConnectContext newContext(RecordingMysqlChannel channel) {
        return new ConnectContext(new MysqlProtocolAdapter(channel));
    }

    private static List<byte[]> payloads(RecordingMysqlChannel channel) {
        return channel.getOutbound().stream().map(RecordedPacket::getPayload).collect(Collectors.toList());
    }
}
