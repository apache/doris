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

import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.flight.CallOption
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.flight.CallOptions
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.flight.CloseSessionRequest
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.flight.FlightClient
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.flight.FlightRuntimeException
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.flight.FlightStatusCode
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.flight.Location
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.memory.RootAllocator
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.vector.BigIntVector
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.vector.Decimal256Vector
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.vector.Float8Vector
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.vector.IntVector
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.vector.TimeStampMicroTZVector
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.vector.TimeStampNanoVector
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.vector.VarCharVector
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.vector.VectorSchemaRoot

import java.sql.DriverManager
import java.sql.Types

suite("test_prepared_query_parameters", "arrow_flight_sql") {
    def config = context.config.otherConfigs
    def location = Location.forGrpcInsecure(config.get("extArrowFlightSqlHost"),
            Integer.parseInt(config.get("extArrowFlightSqlPort")))
    Class.forName("org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver")
    def jdbcUrl = "jdbc:arrow-flight-sql://${config.get('extArrowFlightSqlHost')}:" +
            "${config.get('extArrowFlightSqlPort')}?useEncryption=false"
    sql "DROP TABLE IF EXISTS ${context.dbName}.flight_prepared_parameter_rows"
    sql """CREATE TABLE ${context.dbName}.flight_prepared_parameter_rows (id BIGINT NOT NULL, label VARCHAR(32) NULL)
            DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')"""
    sql """INSERT INTO ${context.dbName}.flight_prepared_parameter_rows
            VALUES (1, 'one'), (2, 'two'), (3, NULL), (4, 'four')"""
    DriverManager.getConnection(jdbcUrl, config.get("extArrowFlightSqlUser"),
            config.get("extArrowFlightSqlPassword")).withCloseable { connection ->
        // Exercise JDBC's schema-driven binder and query classifier, not only direct vector uploads.
        connection.prepareStatement("SELECT CAST(? AS BIGINT) AS value").withCloseable { statement ->
            assertEquals(1, statement.getMetaData().getColumnCount())
            assertEquals(Types.BIGINT, statement.getParameterMetaData().getParameterType(1))
            [42L, -7L, Long.MAX_VALUE].each { value ->
                statement.setLong(1, value)
                assertTrue(statement.execute())
                statement.getResultSet().withCloseable { result ->
                    assertTrue(result.next())
                    assertEquals(value, result.getLong(1))
                    assertTrue(!result.next())
                }
            }
            statement.setNull(1, Types.BIGINT)
            statement.executeQuery().withCloseable { result ->
                assertTrue(result.next())
                assertEquals(null, result.getObject(1))
                assertTrue(!result.next())
            }
        }
        connection.prepareStatement("SELECT CAST(? AS BIGINT), CAST(? AS STRING), CAST(? AS DOUBLE)")
                .withCloseable { statement ->
            statement.setLong(1, 17L)
            statement.setString(2, "quoted ' ? 中文")
            statement.setDouble(3, 2.5d)
            statement.executeQuery().withCloseable { result ->
                assertTrue(result.next())
                assertEquals(17L, result.getLong(1))
                assertEquals("quoted ' ? 中文", result.getString(2))
                assertEquals(2.5d, result.getDouble(3))
                assertTrue(!result.next())
            }
        }
        connection.prepareStatement('SELECT number FROM numbers("number"="10") '
                + 'WHERE number >= ? AND ? > number ORDER BY number').withCloseable { statement ->
            [[2L, 5L], [6L, 9L]].each { bounds ->
                statement.setLong(1, bounds[0])
                statement.setLong(2, bounds[1])
                statement.executeQuery().withCloseable { result ->
                    def rows = []
                    while (result.next()) {
                        rows.add(result.getLong(1))
                    }
                    assertEquals((bounds[0]..<bounds[1]).toList(), rows)
                }
            }
        }
        ["number IN (?, ?)": [2L, 5L], "number BETWEEN ? AND ?": [2L, 3L, 4L, 5L],
         "? IN (number, ?)": [2L], "? BETWEEN number AND ?": [0L, 1L, 2L]].each {
                predicate, expected ->
            connection.prepareStatement('SELECT number FROM numbers("number"="10") WHERE '
                    + predicate + ' ORDER BY number').withCloseable { statement ->
                statement.setLong(1, 2L)
                statement.setLong(2, 5L)
                statement.executeQuery().withCloseable { result ->
                    def rows = []
                    while (result.next()) {
                        rows.add(result.getLong(1))
                    }
                    assertEquals(expected, rows)
                }
            }
        }
        ["? IN (number, number)", "? BETWEEN number AND number"].each { predicate ->
            connection.prepareStatement('SELECT number FROM numbers("number"="10") WHERE '
                    + predicate + ' ORDER BY number').withCloseable { statement ->
                assertEquals(Types.BIGINT, statement.getParameterMetaData().getParameterType(1))
                statement.setLong(1, 3L)
                statement.executeQuery().withCloseable { result ->
                    assertTrue(result.next())
                    assertEquals(3L, result.getLong(1))
                    assertTrue(!result.next())
                }
            }
        }
        connection.prepareStatement("SELECT CAST(ip AS STRING) FROM "
                + "(SELECT CAST('192.0.2.1' AS IPV4) AS ip) t WHERE ip = ?").withCloseable { statement ->
            statement.setString(1, "192.0.2.1")
            statement.executeQuery().withCloseable { result ->
                assertTrue(result.next())
                assertEquals("192.0.2.1", result.getString(1))
                assertTrue(!result.next())
            }
        }
        connection.prepareStatement("WITH c AS (SELECT CAST(? AS BIGINT) AS n) SELECT n FROM c")
                .withCloseable { statement ->
            assertEquals(Types.BIGINT, statement.getParameterMetaData().getParameterType(1))
            statement.setLong(1, 42L)
            statement.executeQuery().withCloseable { result ->
                assertTrue(result.next())
                assertEquals(42L, result.getLong(1))
                assertTrue(!result.next())
            }
        }
        connection.prepareStatement("SELECT CAST(CAST(? AS TIME(6)) AS STRING)").withCloseable { statement ->
            statement.setString(1, "00:00:00.123456")
            statement.executeQuery().withCloseable { result ->
                assertTrue(result.next())
                assertEquals("00:00:00.123456", result.getString(1))
                assertTrue(!result.next())
            }
        }
        connection.prepareStatement('SELECT 1 AS v FROM numbers("number"="1") WHERE ? IN '
                + "(SELECT id FROM ${context.dbName}.flight_prepared_parameter_rows)").withCloseable { statement ->
            assertEquals(Types.BIGINT, statement.getParameterMetaData().getParameterType(1))
            [2L, 5L].each { value ->
                statement.setLong(1, value)
                statement.executeQuery().withCloseable { result ->
                    assertEquals(value == 2L, result.next())
                    assertTrue(!result.next())
                }
            }
        }
        connection.prepareStatement("SELECT label FROM ${context.dbName}.flight_prepared_parameter_rows "
                + "WHERE id >= ? AND id < ? ORDER BY id")
                .withCloseable { statement ->
            assertEquals(Types.BIGINT, statement.getParameterMetaData().getParameterType(1))
            [[1L, 3L, ["one", "two"]], [3L, 5L, [null, "four"]]].each { bounds ->
                statement.setLong(1, bounds[0])
                statement.setLong(2, bounds[1])
                statement.executeQuery().withCloseable { result ->
                    def labels = []
                    while (result.next()) {
                        labels.add(result.getString(1))
                    }
                    assertEquals(bounds[2], labels)
                }
            }
        }
    }
    new RootAllocator().withCloseable { allocator ->
        FlightClient.builder(allocator, location).build().withCloseable { flight ->
            def token = flight.authenticateBasicToken(config.get("extArrowFlightSqlUser"),
                    config.get("extArrowFlightSqlPassword")).get()
            CallOption[] options = [token, CallOptions.timeout(30, java.util.concurrent.TimeUnit.SECONDS)]
            def client = new FlightSqlClient(flight)
            def fetch = { info ->
                def rows = []
                info.getEndpoints().each { endpoint ->
                    def resultLocation = endpoint.getLocations().isEmpty() ? location : endpoint.getLocations()[0]
                    FlightClient.builder(allocator, resultLocation).build().withCloseable { resultClient ->
                        resultClient.getStream(endpoint.getTicket(), options).withCloseable { stream ->
                            while (stream.next()) {
                                def root = stream.getRoot()
                                for (int row = 0; row < root.getRowCount(); row++) {
                                    rows.add(root.getFieldVectors().collect { vector ->
                                        def value = vector.getObject(row)
                                        value == null ? null : value.toString()
                                    })
                                }
                            }
                        }
                    }
                }
                rows
            }
            try {
                def prepared = client.prepare("SELECT CAST(? AS BIGINT) AS value", options)
                try {
                    new BigIntVector("value", allocator).withCloseable { value ->
                        VectorSchemaRoot.of(value).withCloseable { root ->
                            prepared.setParameters(root)
                            [42L, -7L, Long.MAX_VALUE].each { expected ->
                                value.setSafe(0, expected)
                                root.setRowCount(1)
                                assertEquals([[expected.toString()]], fetch(prepared.execute(options)))
                            }
                            // Compressed DoPut messages reach the FE without a known decompressed length.
                            def gzip = { stub -> stub.withCompression("gzip") } as CallOptions.GrpcCallOption
                            CallOption[] compressed = options + gzip
                            value.setSafe(0, 23L)
                            assertEquals([["23"]], fetch(prepared.execute(compressed)))
                            value.setNull(0)
                            assertEquals([[null]], fetch(prepared.execute(options)))
                            value.setSafe(0, 1L)
                            value.setSafe(1, 2L)
                            root.setRowCount(2)
                            try {
                                prepared.execute(options)
                                assertTrue(false, "Multiple parameter rows must not silently execute only the first")
                            } catch (FlightRuntimeException e) {
                                assertEquals(FlightStatusCode.UNIMPLEMENTED, e.status().code())
                            }
                            root.setRowCount(1)
                            value.setSafe(0, 3L)
                            assertEquals([["3"]], fetch(prepared.execute(options)))
                        }
                    }
                } finally {
                    // Close must use the same authenticated session that owns the prepared handle.
                    prepared.close(options)
                }
                prepared = client.prepare("SELECT ? AS value", options)
                try {
                    VectorSchemaRoot.of(new BigIntVector("value", allocator)).withCloseable { root ->
                        root.getVector(0).setSafe(0, 21L)
                        root.setRowCount(1)
                        prepared.setParameters(root)
                        assertEquals([["21"]], fetch(prepared.execute(options)))
                    }
                } finally {
                    prepared.close(options)
                }
                prepared = client.prepare("SELECT CAST(? AS BIGINT) AS n, NULL AS marker", options)
                try {
                    VectorSchemaRoot.of(new BigIntVector("n", allocator)).withCloseable { root ->
                        root.getVector(0).setSafe(0, 39L)
                        root.setRowCount(1)
                        prepared.setParameters(root)
                        assertEquals([["39", null]], fetch(prepared.execute(options)))
                    }
                } finally {
                    prepared.close(options)
                }
                prepared = client.prepare("SELECT CAST(CAST(? AS TIMESTAMP_NS) AS STRING)", options)
                try {
                    VectorSchemaRoot.of(new TimeStampNanoVector("n", allocator)).withCloseable { root ->
                        prepared.setParameters(root)
                        [[-1L, "1969-12-31 23:59:59.999999999"],
                                [1L, "1970-01-01 00:00:00.000000001"]].each { value ->
                            root.getVector(0).setSafe(0, value[0])
                            root.setRowCount(1)
                            assertEquals([[value[1]]], fetch(prepared.execute(options)))
                        }
                    }
                } finally {
                    prepared.close(options)
                }
                prepared = client.prepare("SELECT SHA2('abc', CAST(? AS INT))", options)
                try {
                    VectorSchemaRoot.of(new IntVector("bits", allocator)).withCloseable { root ->
                        root.getVector(0).setSafe(0, 256)
                        root.setRowCount(1)
                        prepared.setParameters(root)
                        assertEquals([["ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"]],
                                fetch(prepared.execute(options)))
                    }
                } finally {
                    prepared.close(options)
                }
                prepared = client.prepare("SELECT CAST(? AS BIGINT), CAST(? AS STRING), CAST(? AS DOUBLE)", options)
                try {
                    VectorSchemaRoot.of(new BigIntVector("n", allocator), new VarCharVector("s", allocator),
                            new Float8Vector("f", allocator)).withCloseable { root ->
                        String text = "quoted ' text ? with Unicode 中文"
                        root.getVector(0).setSafe(0, 17L)
                        root.getVector(1).setSafe(0, text.getBytes("UTF-8"))
                        root.getVector(2).setSafe(0, 2.5d)
                        root.setRowCount(1)
                        prepared.setParameters(root)
                        assertEquals([["17", text, "2.5"]], fetch(prepared.execute(options)))
                    }
                } finally {
                    prepared.close(options)
                }
                prepared = client.prepare('SELECT number FROM numbers("number"="10") '
                        + 'WHERE number >= ? AND number < ? ORDER BY number', options)
                try {
                    VectorSchemaRoot.of(new BigIntVector("lower", allocator),
                            new BigIntVector("upper", allocator)).withCloseable { root ->
                        root.setRowCount(1)
                        prepared.setParameters(root)
                        [[2L, 5L], [6L, 9L]].each { bounds ->
                            root.getVector(0).setSafe(0, bounds[0])
                            root.getVector(1).setSafe(0, bounds[1])
                            root.setRowCount(1)
                            assertEquals((bounds[0]..<bounds[1]).collect { [it.toString()] },
                                    fetch(prepared.execute(options)))
                        }
                    }
                } finally {
                    prepared.close(options)
                }
                def decimalSetting = fetch(client.execute("SHOW VARIABLES LIKE 'enable_decimal256'", options))[0][1]
                try {
                    fetch(client.execute("SET enable_decimal256=true", options))
                    prepared = client.prepare("SELECT CAST(CAST(? AS DECIMALV3(40,4)) AS STRING)", options)
                    try {
                        VectorSchemaRoot.create(prepared.getParameterSchema(), allocator).withCloseable { root ->
                            assertTrue(root.getVector(0) instanceof Decimal256Vector)
                            def value = new BigDecimal("123456789012345678901234567890123456.1234")
                            root.getVector(0).setSafe(0, value)
                            root.setRowCount(1)
                            prepared.setParameters(root)
                            assertEquals([[value.toPlainString()]], fetch(prepared.execute(options)))
                        }
                    } finally {
                        prepared.close(options)
                    }
                } finally {
                    fetch(client.execute("SET enable_decimal256=${decimalSetting}".toString(), options))
                }
                // The second parameter gets its type from the first only after binding.
                prepared = client.prepare("SELECT 1 AS v FROM (SELECT ? AS x) t WHERE x = ?", options)
                try {
                    VectorSchemaRoot.of(new BigIntVector("x", allocator),
                            new BigIntVector("y", allocator)).withCloseable { root ->
                        prepared.setParameters(root)
                        [[7L, 7L, [["1"]]], [7L, 8L, []], [9L, 9L, [["1"]]]].each { values ->
                            root.getVector(0).setSafe(0, values[0])
                            root.getVector(1).setSafe(0, values[1])
                            root.setRowCount(1)
                            assertEquals(values[2], fetch(prepared.execute(options)))
                        }
                    }
                } finally {
                    prepared.close(options)
                }
                def originalZone = fetch(client.execute("SHOW VARIABLES LIKE 'time_zone'", options))[0][1]
                try {
                    ["UTC", "Asia/Shanghai", "America/New_York"].each { sessionZone ->
                        fetch(client.execute("SET time_zone='${sessionZone}'".toString(), options))
                        prepared = client.prepare('SELECT number FROM numbers("number"="3") '
                                + 'WHERE CAST(? AS TIMESTAMPTZ(6)) = CAST(? AS TIMESTAMPTZ(6)) ORDER BY number', options)
                        try {
                            assertEquals(sessionZone,
                                    prepared.getParameterSchema().getFields()[0].getType().getTimezone())
                            ["UTC", "America/New_York"].each { inputZone ->
                                VectorSchemaRoot.of(new TimeStampMicroTZVector("instant", allocator, inputZone),
                                        new VarCharVector("expected", allocator)).withCloseable { root ->
                                    prepared.setParameters(root)
                                    // The timezone annotation must not shift the epoch or change predicate matches.
                                    [[0L, "1970-01-01 00:00:00+00:00"],
                                            [-1L, "1969-12-31 23:59:59.999999+00:00"],
                                            [1234567L, "1970-01-01 00:00:01.234567+00:00"],
                                            [1710054000000000L, "2024-03-10 07:00:00+00:00"]].each { value ->
                                        root.getVector(0).setSafe(0, value[0])
                                        root.getVector(1).setSafe(0, value[1].getBytes("UTF-8"))
                                        root.setRowCount(1)
                                        assertEquals([["0"], ["1"], ["2"]], fetch(prepared.execute(options)))
                                    }
                                    root.getVector(0).setNull(0)
                                    assertEquals([], fetch(prepared.execute(options)))
                                }
                            }
                        } finally {
                            prepared.close(options)
                        }
                    }
                } finally {
                    fetch(client.execute("SET time_zone='${originalZone}'".toString(), options))
                }
                assertEquals([["1"]], fetch(client.execute("SELECT 1", options)))
            } finally {
                flight.closeSession(new CloseSessionRequest(), options)
            }
        }
    }
}
