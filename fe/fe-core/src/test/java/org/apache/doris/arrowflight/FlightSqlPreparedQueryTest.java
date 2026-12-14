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

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.arrowflight.protocol.FlightProtocolAdapter;
import org.apache.doris.arrowflight.protocol.FlightProtocolAdapter.PreparedQuery;
import org.apache.doris.arrowflight.protocol.FlightProtocolAdapter.PreparedUpload;
import org.apache.doris.arrowflight.sessions.FlightSessionsManager;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeStampNsLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.base.Strings;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.AsyncPutListener;
import org.apache.arrow.flight.CallHeaders;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionClosePreparedStatementRequest;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionCreatePreparedStatementRequest;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionCreatePreparedStatementResult;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandPreparedStatementQuery;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Types;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class FlightSqlPreparedQueryTest extends TestWithFeService {
    private RootAllocator allocator;
    private FlightServer server;
    private FlightClient client;
    private FlightSqlClient sqlClient;
    private DorisFlightSqlProducer producer;
    private ConnectContext flightContext;

    @Override
    protected void runBeforeAll() throws Exception {
        allocator = new RootAllocator();
        flightContext = ConnectContext.forFlight("parameter-peer");
        flightContext.setEnv(connectContext.getEnv());
        flightContext.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        flightContext.setSessionVariable(VariableMgr.cloneSessionVariable(connectContext.getSessionVariable()));
        flightContext.setRemoteIP(connectContext.getRemoteIP());
        FlightSessionsManager sessions = Mockito.mock(FlightSessionsManager.class);
        Mockito.when(sessions.getConnectContext("parameter-peer")).thenReturn(flightContext);
        producer = new DorisFlightSqlProducer(Location.forGrpcInsecure("127.0.0.1", 0), sessions);
        server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), producer)
                .headerAuthenticator(headers -> new CallHeaderAuthenticator.AuthResult() {
                    @Override
                    public String getPeerIdentity() {
                        return "parameter-peer";
                    }

                    @Override
                    public void appendToOutgoingHeaders(CallHeaders headers) {
                        headers.insert("authorization", "Bearer parameter-peer");
                    }
                }).build().start();
        client = FlightClient.builder(allocator, server.getLocation()).build();
        sqlClient = new FlightSqlClient(client);
    }

    @Override
    protected void runAfterAll() throws Exception {
        java.lang.reflect.Field executor = DorisFlightSqlProducer.class.getDeclaredField("executorService");
        executor.setAccessible(true);
        ((ExecutorService) executor.get(producer)).shutdownNow();
        FlightProtocolAdapter.of(flightContext).tearDown();
        AutoCloseables.close(sqlClient, server, producer, flightContext.getFlightSqlChannel()::close, allocator);
    }

    private CommandPreparedStatementQuery prepare(String sql) throws Exception {
        Action action = new Action("CreatePreparedStatement", Any.pack(
                ActionCreatePreparedStatementRequest.newBuilder().setQuery(sql).build()).toByteArray());
        ActionCreatePreparedStatementResult prepared = Any.parseFrom(client.doAction(action).next().getBody())
                .unpack(ActionCreatePreparedStatementResult.class);
        Assertions.assertFalse(prepared.getDatasetSchema().isEmpty());
        return CommandPreparedStatementQuery.newBuilder()
                .setPreparedStatementHandle(prepared.getPreparedStatementHandle()).build();
    }

    private void bind(CommandPreparedStatementQuery command, VectorSchemaRoot root) {
        AsyncPutListener listener = new AsyncPutListener();
        FlightClient.ClientStreamListener writer = client.startPut(
                FlightDescriptor.command(Any.pack(command).toByteArray()), root, listener);
        writer.putNext();
        writer.completed();
        listener.getResult();
    }

    private String id(CommandPreparedStatementQuery command) {
        return command.getPreparedStatementHandle().toStringUtf8().substring("parameter-peer:".length());
    }

    private Schema schema(CommandPreparedStatementQuery command) {
        return client.getSchema(FlightDescriptor.command(Any.pack(command).toByteArray())).getSchema();
    }

    @Test
    public void jdbcPrepareAdvertisesResultAndParameterTypes() throws Exception {
        Class.forName("org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver");
        try (Connection connection = DriverManager.getConnection("jdbc:arrow-flight-sql://127.0.0.1:"
                + server.getPort() + "?useEncryption=false", "fixture", "fixture");
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT CAST(? AS BIGINT) AS n, CAST(? AS STRING) AS s, CAST(? AS DOUBLE) AS d")) {
            Assertions.assertEquals(3, statement.getMetaData().getColumnCount());
            for (int i = 0; i < 3; i++) {
                int type = new int[] {Types.BIGINT, Types.VARCHAR, Types.DOUBLE}[i];
                Assertions.assertEquals(type, statement.getMetaData().getColumnType(i + 1));
                Assertions.assertEquals(type, statement.getParameterMetaData().getParameterType(i + 1));
            }
        }
    }

    @Test
    public void jdbcPrepareInfersRangePredicateTypes() throws Exception {
        Class.forName("org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver");
        try (Connection connection = DriverManager.getConnection("jdbc:arrow-flight-sql://127.0.0.1:"
                + server.getPort() + "?useEncryption=false", "fixture", "fixture");
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT number FROM numbers(\"number\"=\"10\") WHERE number >= ? AND ? > number")) {
            Assertions.assertEquals(Types.BIGINT, statement.getParameterMetaData().getParameterType(1));
            Assertions.assertEquals(Types.BIGINT, statement.getParameterMetaData().getParameterType(2));
            Assertions.assertEquals(Types.BIGINT, statement.getMetaData().getColumnType(1));
        }
    }

    @Test
    public void jdbcPrepareInfersInAndBetweenParameterTypes() throws Exception {
        Class.forName("org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver");
        try (Connection connection = DriverManager.getConnection("jdbc:arrow-flight-sql://127.0.0.1:"
                + server.getPort() + "?useEncryption=false", "fixture", "fixture")) {
            for (String predicate : List.of("number IN (?, ?)", "number BETWEEN ? AND ?")) {
                try (PreparedStatement statement = connection.prepareStatement(
                        "SELECT number FROM numbers(\"number\"=\"10\") WHERE " + predicate)) {
                    Assertions.assertEquals(Types.BIGINT, statement.getParameterMetaData().getParameterType(1));
                    Assertions.assertEquals(Types.BIGINT, statement.getParameterMetaData().getParameterType(2));
                }
            }
        }
    }

    @Test
    public void valueDependentFunctionValidatesTheUploadedValue() throws Exception {
        for (String argument : List.of("?", "CAST(? AS INT)")) {
            CommandPreparedStatementQuery command = prepare("SELECT SHA2('abc', " + argument + ") AS digest");
            try (VectorSchemaRoot root = VectorSchemaRoot.of(new IntVector("bits", allocator))) {
                IntVector bits = (IntVector) root.getVector(0);
                bits.setSafe(0, 255);
                root.setRowCount(1);
                FlightRuntimeException invalid = Assertions.assertThrows(
                        FlightRuntimeException.class, () -> bind(command, root));
                Assertions.assertEquals(FlightStatusCode.INVALID_ARGUMENT, invalid.status().code());
                bits.setSafe(0, 256);
                bind(command, root);
                Assertions.assertEquals(new ArrowType.Utf8(), schema(command).getFields().get(0).getType());
            }
        }
    }

    @Test
    public void canBindWhenTheResultSchemaRequiresExecution() throws Exception {
        CommandPreparedStatementQuery command = prepare("SELECT CAST(? AS BIGINT) AS n, NULL AS marker");
        try (VectorSchemaRoot root = VectorSchemaRoot.of(new BigIntVector("n", allocator))) {
            ((BigIntVector) root.getVector(0)).setSafe(0, 39);
            root.setRowCount(1);
            bind(command, root);
            FlightRuntimeException unavailable = Assertions.assertThrows(
                    FlightRuntimeException.class, () -> schema(command));
            Assertions.assertEquals(FlightStatusCode.UNIMPLEMENTED, unavailable.status().code());
            Assertions.assertEquals(39L, flightContext.getPreparedQuery(id(command)).getParameters().get(0).getValue());
        }
    }

    @Test
    public void boundHandlesExpireWhenOnlyTheParameterTypeChanges() throws Exception {
        createDatabase("flight_parameter_metadata");
        String view = "flight_parameter_metadata.binding_input";
        createView("CREATE VIEW " + view + " AS SELECT CAST(1 AS BIGINT) AS x");
        String query = "SELECT 1 AS v FROM " + view + " WHERE x = ?";
        CommandPreparedStatementQuery forSchema = prepare(query);
        CommandPreparedStatementQuery forExecution = prepare(query);
        try (VectorSchemaRoot root = VectorSchemaRoot.of(new BigIntVector("x", allocator))) {
            ((BigIntVector) root.getVector(0)).setSafe(0, 1);
            root.setRowCount(1);
            bind(forSchema, root);
            bind(forExecution, root);
        }
        dropView("DROP VIEW " + view);
        createView("CREATE VIEW " + view + " AS SELECT CAST(1 AS DOUBLE) AS x");
        FlightRuntimeException schemaFailure = Assertions.assertThrows(
                FlightRuntimeException.class, () -> schema(forSchema));
        Assertions.assertEquals(FlightStatusCode.NOT_FOUND, schemaFailure.status().code());
        FlightRuntimeException executionFailure = Assertions.assertThrows(FlightRuntimeException.class,
                () -> client.getInfo(FlightDescriptor.command(Any.pack(forExecution).toByteArray())));
        Assertions.assertEquals(FlightStatusCode.NOT_FOUND, executionFailure.status().code());
    }

    @Test
    public void bindsUnzonedNanosecondTimestampsAtAdvertisedPrecision() throws Exception {
        CommandPreparedStatementQuery command = prepare("SELECT CAST(? AS TIMESTAMP_NS) AS n");
        try (VectorSchemaRoot root = VectorSchemaRoot.of(new TimeStampNanoVector("n", allocator))) {
            TimeStampNanoVector nanos = (TimeStampNanoVector) root.getVector(0);
            for (long value : new long[] {-1, 1}) {
                nanos.setSafe(0, value);
                root.setRowCount(1);
                bind(command, root);
                Assertions.assertEquals(new ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.NANOSECOND,
                        null), schema(command).getFields().get(0).getType());
                String expected = value < 0 ? "1969-12-31 23:59:59.999999999" : "1970-01-01 00:00:00.000000001";
                Assertions.assertEquals(expected, flightContext.getPreparedQuery(id(command))
                        .getParameters().get(0).getStringValue());
            }
        }
    }

    @Test
    public void jdbcPreparePreservesInnerCastsAndSubqueryTypes() throws Exception {
        Class.forName("org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver");
        try (Connection connection = DriverManager.getConnection("jdbc:arrow-flight-sql://127.0.0.1:"
                + server.getPort() + "?useEncryption=false", "fixture", "fixture");
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT CAST(CAST(? AS BIGINT) AS STRING), (SELECT CAST(? AS DOUBLE))")) {
            Assertions.assertEquals(Types.BIGINT, statement.getParameterMetaData().getParameterType(1));
            Assertions.assertEquals(Types.DOUBLE, statement.getParameterMetaData().getParameterType(2));
            Assertions.assertEquals(Types.VARCHAR, statement.getMetaData().getColumnType(1));
            Assertions.assertEquals(Types.DOUBLE, statement.getMetaData().getColumnType(2));
        }
    }

    @Test
    public void unknownParameterTypesAreNotInvented() throws Exception {
        try (FlightSqlClient.PreparedStatement statement = sqlClient.prepare("SELECT ? AS value")) {
            Assertions.assertEquals(new ArrowType.Null(),
                    statement.getParameterSchema().getFields().get(0).getType());
        }
    }

    @Test
    public void invalidSqlReportsClientErrorOverFlight() throws Exception {
        for (String query : Arrays.asList("SELEC 1", "SELECT definitely_missing_schema_column",
                "SELECT CAST(? AS BIGINT) FROM missing_parameter_table")) {
            FlightRuntimeException prepareFailure = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> sqlClient.prepare(query));
            Assertions.assertEquals(FlightStatusCode.INVALID_ARGUMENT, prepareFailure.status().code());
            FlightRuntimeException schemaFailure = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> sqlClient.getExecuteSchema(query));
            Assertions.assertEquals(FlightStatusCode.INVALID_ARGUMENT, schemaFailure.status().code());
            try (FlightSqlClient.PreparedStatement statement = sqlClient.prepare("SELECT 1 AS id")) {
                Assertions.assertEquals("id", statement.getResultSetSchema().getFields().get(0).getName());
            }
        }
    }

    @Test
    public void unsupportedParameterVectorsDoNotRestrictResultTypes() throws Exception {
        try (FlightSqlClient.PreparedStatement statement = sqlClient.prepare("SELECT CAST(? AS ARRAY<INT>)")) {
            Assertions.assertEquals(new ArrowType.Null(),
                    statement.getParameterSchema().getFields().get(0).getType());
            Assertions.assertEquals(new ArrowType.List(),
                    statement.getResultSetSchema().getFields().get(0).getType());
        }
        try (FlightSqlClient.PreparedStatement statement = sqlClient.prepare(
                "SELECT CAST(CAST(? AS STRING) AS ARRAY<INT>)")) {
            Assertions.assertEquals(new ArrowType.Utf8(),
                    statement.getParameterSchema().getFields().get(0).getType());
            Assertions.assertEquals(new ArrowType.List(),
                    statement.getResultSetSchema().getFields().get(0).getType());
        }
    }

    @Test
    public void bindsAndRebindsIntegerQueryOverFlight() throws Exception {
        CommandPreparedStatementQuery command = prepare("SELECT CAST(? AS BIGINT) AS value");
        Assertions.assertEquals(new ArrowType.Int(64, true), schema(command).getFields().get(0).getType());
        FlightRuntimeException unbound = Assertions.assertThrows(FlightRuntimeException.class,
                () -> client.getInfo(FlightDescriptor.command(Any.pack(command).toByteArray())));
        Assertions.assertEquals(FlightStatusCode.INVALID_ARGUMENT, unbound.status().code());
        try (BigIntVector value = new BigIntVector("parameter", allocator);
                VectorSchemaRoot root = VectorSchemaRoot.of(value)) {
            for (long expected : new long[] {42, -7, Long.MAX_VALUE}) {
                value.setSafe(0, expected);
                root.setRowCount(1);
                bind(command, root);
                Assertions.assertEquals(new ArrowType.Int(64, true), schema(command).getFields().get(0).getType());
                Assertions.assertEquals(expected, flightContext.getPreparedQuery(id(command)).getParameters().get(0).getValue());
            }
        } finally {
            flightContext.removePreparedQuery(id(command));
        }
    }

    @Test
    public void bindsMixedTypesAndPreservesQuotedText() throws Exception {
        String query = "SELECT CAST(? AS BIGINT) AS n, CAST(? AS STRING) AS text, CAST(? AS DOUBLE) AS fraction";
        CommandPreparedStatementQuery command = prepare(query);
        try (BigIntVector n = new BigIntVector("n", allocator);
                VarCharVector text = new VarCharVector("text", allocator);
                Float8Vector fraction = new Float8Vector("fraction", allocator);
                VectorSchemaRoot root = VectorSchemaRoot.of(n, text, fraction)) {
            String expected = "中文 ' ? \\ ; SELECT 2";
            n.setSafe(0, 17);
            text.setSafe(0, expected.getBytes(StandardCharsets.UTF_8));
            fraction.setSafe(0, 2.5);
            root.setRowCount(1);
            bind(command, root);
            List<Literal> parameters = flightContext.getPreparedQuery(id(command)).getParameters();
            Assertions.assertEquals(17L, parameters.get(0).getValue());
            Assertions.assertEquals(expected, parameters.get(1).getValue());
            Assertions.assertEquals(2.5, parameters.get(2).getValue());
            Assertions.assertEquals(3, schema(command).getFields().size());
            // Exercise the execution parser hook without requiring a BE in the FE unit test fixture.
            try (FlightSqlConnectProcessor processor = new FlightSqlConnectProcessor(flightContext)) {
                java.lang.reflect.Field bindings = FlightSqlConnectProcessor.class.getDeclaredField("parameters");
                bindings.setAccessible(true);
                bindings.set(processor, parameters);
                List<StatementBase> statements = processor.parseWithFallback(query, query,
                        flightContext.getSessionVariable());
                StatementContext statement = ((LogicalPlanAdapter) statements.get(0))
                        .getStatementContext();
                try {
                    for (int i = 0; i < parameters.size(); i++) {
                        Assertions.assertEquals(parameters.get(i), statement.getIdToPlaceholderRealExpr().get(
                                statement.getPlaceholders().get(i).getPlaceholderId()));
                    }
                } finally {
                    statement.close();
                    statement.closeConnectorStatementScope();
                }
            }
        } finally {
            connectContext.setThreadLocalInfo();
            flightContext.removePreparedQuery(id(command));
        }
    }

    @Test
    public void failedRebindInvalidatesOldValuesAndConnectionRecovers() throws Exception {
        CommandPreparedStatementQuery command = prepare("SELECT ? AS value");
        try (IntVector value = new IntVector("value", allocator);
                VectorSchemaRoot root = VectorSchemaRoot.of(value)) {
            value.setSafe(0, 1);
            root.setRowCount(1);
            bind(command, root);
            value.setSafe(1, 2);
            root.setRowCount(2);
            FlightRuntimeException failure = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> bind(command, root));
            Assertions.assertEquals(FlightStatusCode.UNIMPLEMENTED, failure.status().code());
            Assertions.assertNull(flightContext.getPreparedQuery(id(command)).getParameters());
            Assertions.assertThrows(FlightRuntimeException.class,
                    () -> client.getInfo(FlightDescriptor.command(Any.pack(command).toByteArray())));
            root.setRowCount(1);
            value.setSafe(0, 3);
            bind(command, root);
            Assertions.assertEquals(new ArrowType.Int(32, true), schema(command).getFields().get(0).getType());
            value.setNull(0);
            bind(command, root);
            Assertions.assertTrue(flightContext.getPreparedQuery(id(command)).getParameters().get(0) instanceof NullLiteral);
        } finally {
            flightContext.removePreparedQuery(id(command));
        }
        Assertions.assertNotNull(sqlClient.getExecuteSchema("SELECT 1"));
    }

    @Test
    public void convertsDetachedValuesAndTypedNulls() {
        try (IntVector value = new IntVector("value", allocator);
                VarCharVector text = new VarCharVector("text", allocator);
                VectorSchemaRoot root = VectorSchemaRoot.of(value, text)) {
            value.setSafe(0, 12);
            text.setNull(0);
            root.setRowCount(1);
            List<Literal> literals = FlightSqlParameters.convert(root);
            value.setSafe(0, 99);
            Assertions.assertEquals(12, literals.get(0).getValue());
            Assertions.assertTrue(literals.get(1) instanceof NullLiteral);
            Assertions.assertEquals(StringType.INSTANCE, literals.get(1).getDataType());
        }
    }

    @Test
    public void validatesWholeUploadInsteadOfUsingFirstBatch() {
        try (IntVector value = new IntVector("value", allocator);
                VectorSchemaRoot root = VectorSchemaRoot.of(value)) {
            value.setSafe(0, 1);
            root.setRowCount(1);
            FlightStream stream = Mockito.mock(FlightStream.class);
            Mockito.when(stream.next()).thenReturn(true, true, false);
            Mockito.when(stream.getRoot()).thenReturn(root);
            Assertions.assertThrows(Exception.class, () -> FlightSqlParameters.read(stream, 1));
            Mockito.verify(stream, Mockito.times(3)).next();
            FlightStream empty = Mockito.mock(FlightStream.class);
            Assertions.assertThrows(Exception.class, () -> FlightSqlParameters.read(empty, 1));
            Assertions.assertEquals(Arrays.asList(), FlightSqlParameters.read(empty, 0));
        }
    }

    @Test
    public void limitsRetainedParametersAcrossHandlesAndReleasesTheirBudget() throws Exception {
        FlightProtocolAdapter protocol = FlightProtocolAdapter.of(ConnectContext.forFlight("budget-peer"));
        List<Literal> parameters = List.of(new StringLiteral(Strings.repeat("x", 512 * 1024)));
        for (int i = 0; i < 15; i++) {
            String id = "p" + i;
            PreparedQuery prepared = registerBinding(protocol, id);
            protocol.completePreparedBinding(id, prepared, protocol.beginPreparedBinding(id, prepared),
                    parameters, null);
        }
        PreparedQuery overflow = registerBinding(protocol, "overflow");
        long version = protocol.beginPreparedBinding("overflow", overflow);
        FlightRuntimeException failure = Assertions.assertThrows(FlightRuntimeException.class,
                () -> protocol.completePreparedBinding("overflow", overflow, version, parameters, null));
        Assertions.assertEquals(FlightStatusCode.RESOURCE_EXHAUSTED, failure.status().code());
        protocol.removePreparedQuery("p0");
        protocol.completePreparedBinding("overflow", overflow, version, parameters, null);

        protocol.beginPreparedBinding("overflow", overflow);
        Assertions.assertNull(overflow.getParameters());
        PreparedQuery replacement = registerBinding(protocol, "replacement");
        protocol.completePreparedBinding("replacement", replacement,
                protocol.beginPreparedBinding("replacement", replacement), parameters, null);
        protocol.tearDown();
        protocol.getChannel().close();
    }

    @Test
    public void rejectsInvalidValuesAndUnsupportedTypes() {
        try (VarCharVector text = new VarCharVector("text", allocator);
                VectorSchemaRoot root = VectorSchemaRoot.of(text)) {
            text.setSafe(0, new byte[] {(byte) 0xc3, (byte) 0x28});
            root.setRowCount(1);
            Assertions.assertThrows(FlightRuntimeException.class, () -> FlightSqlParameters.convert(root));
        }
        try (Float8Vector number = new Float8Vector("number", allocator);
                VectorSchemaRoot root = VectorSchemaRoot.of(number)) {
            number.setSafe(0, Double.POSITIVE_INFINITY);
            root.setRowCount(1);
            Assertions.assertThrows(FlightRuntimeException.class, () -> FlightSqlParameters.convert(root));
        }
        try (VarBinaryVector binary =
                new VarBinaryVector("binary", allocator);
                VectorSchemaRoot root = VectorSchemaRoot.of(binary)) {
            binary.setSafe(0, new byte[] {0, 1});
            root.setRowCount(1);
            FlightRuntimeException error = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> FlightSqlParameters.convert(root));
            Assertions.assertEquals(FlightStatusCode.UNIMPLEMENTED, error.status().code());
        }
    }

    @Test
    public void preservesDecimalAndTemporalPrecision() {
        try (DecimalVector decimal =
                new DecimalVector("decimal", allocator, 20, 6);
                DateDayVector date = new DateDayVector("date", allocator);
                TimeStampMicroVector timestamp =
                        new TimeStampMicroVector("timestamp", allocator);
                VectorSchemaRoot root = VectorSchemaRoot.of(decimal, date, timestamp)) {
            BigDecimal expected = new BigDecimal("12345678901234.567890");
            decimal.setSafe(0, expected);
            date.setSafe(0, -1);
            timestamp.setSafe(0, -1);
            root.setRowCount(1);
            List<Literal> values = FlightSqlParameters.convert(root);
            Assertions.assertEquals(expected, values.get(0).getValue());
            Assertions.assertEquals("1969-12-31", values.get(1).getStringValue());
            Assertions.assertEquals("1969-12-31 23:59:59.999999", values.get(2).getStringValue());
            date.setSafe(0, Integer.MAX_VALUE);
            Assertions.assertThrows(FlightRuntimeException.class, () -> FlightSqlParameters.convert(root));
        }
    }

    @Test
    public void preservesTimestampSemanticsAndNulls() {
        for (String zone : Arrays.asList(null, "", "UTC", "Asia/Shanghai", "America/New_York")) {
            for (org.apache.arrow.vector.types.TimeUnit unit : org.apache.arrow.vector.types.TimeUnit.values()) {
                ArrowType.Timestamp type = new ArrowType.Timestamp(unit, zone);
                long nanosPerUnit = java.util.concurrent.TimeUnit.valueOf(unit.name() + "S").toNanos(1);
                try (VectorSchemaRoot root = VectorSchemaRoot.create(
                        new Schema(Arrays.asList(Field.nullable("value", type))), allocator)) {
                    root.allocateNew();
                    TimeStampVector vector = (TimeStampVector) root.getVector(0);
                    for (long value : new long[] {-1000, 0, 1000}) {
                        vector.setSafe(0, value);
                        root.setRowCount(1);
                        Literal literal = FlightSqlParameters.convert(root).get(0);
                        Assertions.assertEquals(zone != null && !zone.isEmpty(), literal instanceof TimestampTzLiteral);
                        Assertions.assertEquals(java.time.LocalDateTime.of(1970, 1, 1, 0, 0)
                                .plusNanos(value * nanosPerUnit), literal instanceof TimeStampNsLiteral
                                ? ((TimeStampNsLiteral) literal).toJavaDateType()
                                : ((DateTimeLiteral) literal).toJavaDateType());
                    }
                    vector.setNull(0);
                    Literal literal = FlightSqlParameters.convert(root).get(0);
                    Assertions.assertTrue(literal instanceof NullLiteral);
                    boolean zoned = zone != null && !zone.isEmpty();
                    Assertions.assertEquals(zoned ? TimeStampTzType.of(6)
                            : (unit == org.apache.arrow.vector.types.TimeUnit.NANOSECOND
                                    ? TimeStampNsType.INSTANCE : DateTimeV2Type.of(6)), literal.getDataType());
                }
            }
        }
    }

    @Test
    public void rejectsTimezoneTimestampPrecisionLossAndOverflow() {
        for (org.apache.arrow.vector.types.TimeUnit unit : Arrays.asList(
                org.apache.arrow.vector.types.TimeUnit.NANOSECOND, org.apache.arrow.vector.types.TimeUnit.SECOND)) {
            try (VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(Arrays.asList(
                    Field.nullable("value", new ArrowType.Timestamp(unit, "UTC")))), allocator)) {
                root.allocateNew();
                TimeStampVector vector = (TimeStampVector) root.getVector(0);
                long[] values = unit == org.apache.arrow.vector.types.TimeUnit.NANOSECOND
                        ? new long[] {-1, 1, 1001} : new long[] {Long.MIN_VALUE, Long.MAX_VALUE};
                for (long value : values) {
                    vector.setSafe(0, value);
                    root.setRowCount(1);
                    FlightStream stream = Mockito.mock(FlightStream.class);
                    Mockito.when(stream.next()).thenReturn(true, false);
                    Mockito.when(stream.getRoot()).thenReturn(root);
                    FlightRuntimeException failure = Assertions.assertThrows(FlightRuntimeException.class,
                            () -> FlightSqlParameters.read(stream, 1));
                    Assertions.assertEquals(FlightStatusCode.INVALID_ARGUMENT, failure.status().code());
                }
            }
        }
    }

    @Test
    public void bindsTimezoneTimestampInNonUtcSession() throws Exception {
        String previousZone = flightContext.getSessionVariable().getTimeZone();
        try {
            for (String zone : Arrays.asList("Asia/Shanghai", "America/New_York")) {
                flightContext.getSessionVariable().setTimeZone(zone);
                try (FlightSqlClient.PreparedStatement statement = sqlClient.prepare("SELECT CAST(? AS TIMESTAMPTZ(6))")) {
                    Assertions.assertEquals(new ArrowType.Timestamp(
                            org.apache.arrow.vector.types.TimeUnit.MICROSECOND, zone),
                            statement.getParameterSchema().getFields().get(0).getType());
                }
                CommandPreparedStatementQuery command = prepare("SELECT CAST(? AS TIMESTAMPTZ(6))");
                try (VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(Arrays.asList(Field.nullable("value",
                        new ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.MICROSECOND, "UTC")))), allocator)) {
                    root.allocateNew();
                    TimeStampVector vector = (TimeStampVector) root.getVector(0);
                    for (long value : new long[] {0, -1, 1234567}) {
                        vector.setSafe(0, value);
                        root.setRowCount(1);
                        bind(command, root);
                        TimestampTzLiteral literal = (TimestampTzLiteral) flightContext
                                .getPreparedQuery(id(command)).getParameters().get(0);
                        Assertions.assertEquals(java.time.LocalDateTime.of(1970, 1, 1, 0, 0)
                                .plusNanos(value * 1000), literal.toJavaDateType());
                        Assertions.assertEquals(new ArrowType.Timestamp(
                                org.apache.arrow.vector.types.TimeUnit.MICROSECOND, zone),
                                schema(command).getFields().get(0).getType());
                    }
                    vector.setNull(0);
                    bind(command, root);
                    Assertions.assertEquals(TimeStampTzType.of(6), flightContext
                            .getPreparedQuery(id(command)).getParameters().get(0).getDataType());
                } finally {
                    client.doAction(new Action("ClosePreparedStatement", Any.pack(
                            ActionClosePreparedStatementRequest.newBuilder()
                                    .setPreparedStatementHandle(command.getPreparedStatementHandle()).build())
                            .toByteArray())).forEachRemaining(result -> { });
                }
            }
        } finally {
            flightContext.getSessionVariable().setTimeZone(previousZone);
        }
    }

    @Test
    public void rejectsForeignAndClosedHandles() throws Exception {
        CommandPreparedStatementQuery command = prepare("SELECT ?");
        CommandPreparedStatementQuery foreign = CommandPreparedStatementQuery.newBuilder()
                .setPreparedStatementHandle(ByteString.copyFromUtf8("another-peer:handle")).build();
        FlightRuntimeException failure = Assertions.assertThrows(FlightRuntimeException.class, () -> schema(foreign));
        Assertions.assertEquals(FlightStatusCode.INVALID_ARGUMENT, failure.status().code());
        ActionClosePreparedStatementRequest close =
                ActionClosePreparedStatementRequest.newBuilder()
                        .setPreparedStatementHandle(command.getPreparedStatementHandle()).build();
        client.doAction(new Action("ClosePreparedStatement", Any.pack(close).toByteArray())).forEachRemaining(r -> { });
        FlightRuntimeException closed = Assertions.assertThrows(FlightRuntimeException.class, () -> schema(command));
        Assertions.assertEquals(FlightStatusCode.NOT_FOUND, closed.status().code());
    }

    @Test
    public void bindsRangePredicatesAndRejectsWrongParameterCount() throws Exception {
        CommandPreparedStatementQuery command = prepare("SELECT number FROM numbers(\"number\"=\"10\") "
                + "WHERE number >= ? AND number < ? ORDER BY number");
        try (BigIntVector lower = new BigIntVector("lower", allocator);
                BigIntVector upper = new BigIntVector("upper", allocator);
                VectorSchemaRoot root = VectorSchemaRoot.of(lower, upper)) {
            lower.setSafe(0, 2);
            upper.setSafe(0, 5);
            root.setRowCount(1);
            bind(command, root);
            Assertions.assertEquals(new ArrowType.Int(64, true), schema(command).getFields().get(0).getType());
        }
        try (IntVector only = new IntVector("only", allocator);
                VectorSchemaRoot wrong = VectorSchemaRoot.of(only)) {
            only.setSafe(0, 1);
            wrong.setRowCount(1);
            FlightRuntimeException error = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> bind(command, wrong));
            Assertions.assertEquals(FlightStatusCode.INVALID_ARGUMENT, error.status().code());
            Assertions.assertNull(flightContext.getPreparedQuery(id(command)).getParameters());
        } finally {
            flightContext.removePreparedQuery(id(command));
        }
    }

    @Test
    public void sessionCloseDoesNotWaitForExecutionMonitor() throws Exception {
        ConnectContext connection = ConnectContext.forFlight("close-peer");
        FlightProtocolAdapter protocol = FlightProtocolAdapter.of(connection);
        PreparedQuery prepared = registerBinding(protocol, "p");
        long upload = protocol.beginPreparedBinding("p", prepared);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            protocol.runCommand(connection, () -> executor.submit(protocol::tearDown).get(5, TimeUnit.SECONDS));
            Assertions.assertNull(protocol.getPreparedQuery("p"));
            assertCancelledBinding(protocol, prepared, upload);
            FlightRuntimeException failure = Assertions.assertThrows(FlightRuntimeException.class,
                    () -> registerBinding(protocol, "new"));
            Assertions.assertEquals(FlightStatusCode.UNAUTHENTICATED, failure.status().code());
        } finally {
            executor.shutdownNow();
            protocol.getChannel().close();
        }
    }

    @Test
    public void uploadAdmissionIsPerSessionAndIsReleasedOnClose() throws Exception {
        FlightProtocolAdapter protocol = FlightProtocolAdapter.of(ConnectContext.forFlight("admission-peer"));
        try {
            PreparedQuery first = registerBinding(protocol, "first");
            PreparedQuery second = registerBinding(protocol, "second");
            try (PreparedUpload upload = protocol.openPreparedUpload("first", first)) {
                Assertions.assertEquals(1, upload.parameterCount());
                FlightRuntimeException rejected = Assertions.assertThrows(FlightRuntimeException.class,
                        () -> protocol.openPreparedUpload("second", second));
                Assertions.assertEquals(FlightStatusCode.RESOURCE_EXHAUSTED, rejected.status().code());
            }
            try (PreparedUpload upload = protocol.openPreparedUpload("second", second)) {
                Assertions.assertSame(second, upload.prepared());
            }
        } finally {
            protocol.tearDown();
            protocol.getChannel().close();
        }
    }

    @Test
    public void sessionCloseAndDeadlineSignalTheRegisteredReader() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            for (FlightStatusCode expected : List.of(FlightStatusCode.CANCELLED, FlightStatusCode.TIMED_OUT)) {
                FlightProtocolAdapter protocol = FlightProtocolAdapter.of(ConnectContext.forFlight("reader-peer"));
                try (PreparedUpload upload = protocol.openPreparedUpload("p", registerBinding(protocol, "p"))) {
                    CountDownLatch ready = new CountDownLatch(1);
                    CountDownLatch pending = new CountDownLatch(1);
                    Future<FlightStatusCode> status = executor.submit(() -> {
                        upload.startReading();
                        ready.countDown();
                        Assertions.assertThrows(InterruptedException.class, () -> pending.await(5, TimeUnit.SECONDS));
                        FlightRuntimeException cancellation = Assertions.assertThrows(
                                FlightRuntimeException.class, upload::finishReading);
                        Assertions.assertFalse(Thread.currentThread().isInterrupted());
                        return cancellation.status().code();
                    });
                    Assertions.assertTrue(ready.await(5, TimeUnit.SECONDS));
                    if (expected == FlightStatusCode.CANCELLED) {
                        protocol.tearDown();
                    } else {
                        upload.timeOut();
                    }
                    Assertions.assertEquals(expected, status.get(5, TimeUnit.SECONDS));
                } finally {
                    protocol.tearDown();
                    protocol.getChannel().close();
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void supersededUploadCannotOverwriteNewerBindingOrPublishAfterClose() throws Exception {
        FlightProtocolAdapter protocol = FlightProtocolAdapter.of(ConnectContext.forFlight("rebind-peer"));
        try {
            PreparedQuery prepared = registerBinding(protocol, "p");
            long first = protocol.beginPreparedBinding("p", prepared);
            long second = protocol.beginPreparedBinding("p", prepared);
            List<Literal> latest = List.of(new BigIntLiteral(2));
            protocol.completePreparedBinding("p", prepared, second, latest, null);
            assertCancelledBinding(protocol, prepared, first);
            Assertions.assertEquals(latest, prepared.getParameters());

            long third = protocol.beginPreparedBinding("p", prepared);
            protocol.removePreparedQuery("p");
            PreparedQuery replacement = registerBinding(protocol, "p");
            protocol.beginPreparedBinding("p", replacement);
            assertCancelledBinding(protocol, prepared, third);
            Assertions.assertNull(replacement.getParameters());
        } finally {
            protocol.tearDown();
            protocol.getChannel().close();
        }
    }

    private static void assertCancelledBinding(FlightProtocolAdapter protocol, PreparedQuery prepared, long version) {
        FlightRuntimeException failure = Assertions.assertThrows(FlightRuntimeException.class,
                () -> protocol.completePreparedBinding("p", prepared, version, List.of(new BigIntLiteral(1)), null));
        Assertions.assertEquals(FlightStatusCode.CANCELLED, failure.status().code());
    }

    private static PreparedQuery registerBinding(FlightProtocolAdapter protocol, String id) {
        PreparedQuery prepared = new PreparedQuery("SELECT CAST(? AS BIGINT)", null,
                new Schema(List.of(Field.nullable("0", new ArrowType.Int(64, true)))), "internal", "test");
        protocol.addPreparedQuery(id, prepared);
        return prepared;
    }
}
