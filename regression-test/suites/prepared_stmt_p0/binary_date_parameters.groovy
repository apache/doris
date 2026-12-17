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

import com.mysql.cj.jdbc.JdbcConnection
import com.mysql.cj.jdbc.ServerPreparedStatement
import com.mysql.cj.protocol.a.NativePacketPayload

import static com.mysql.cj.protocol.a.NativeConstants.IntegerDataType.*
import static com.mysql.cj.protocol.a.NativeConstants.StringSelfDataType.STRING_LENENC

suite("binary_date_parameters") {
    String url = getServerPrepareJdbcUrl(context.config.jdbcUrl, "regression_test_prepared_stmt_p0") +
            "&emulateUnsupportedPstmts=false"
    connect(context.config.jdbcUser, context.config.jdbcPassword, url) {
        sql "DROP TABLE IF EXISTS prepared_binary_dates"
        sql """CREATE TABLE prepared_binary_dates (dt DATE, amount DECIMAL(24,6), id INT)
               DUPLICATE KEY(dt) DISTRIBUTED BY HASH(dt) BUCKETS 1
               PROPERTIES ('replication_num' = '1')"""
        def connection = context.getConnection().unwrap(JdbcConnection.class)
        connection.prepareStatement("INSERT INTO prepared_binary_dates VALUES (?, ?, ?)").withCloseable { stmt ->
            assertEquals(ServerPreparedStatement, stmt.class)
            stmt.setDate(1, java.sql.Date.valueOf("2024-02-29"))
            stmt.setBigDecimal(2, new BigDecimal("12.340000"))
            stmt.setInt(3, 42)
            stmt.executeUpdate()

            // Reuse the driver's DATE, NEWDECIMAL and LONG bindings with the 7-byte DATE
            // sent by Connector/J 8.0.22. The regression framework's driver sends 4 bytes.
            def packet = new NativePacketPayload(64)
            packet.writeInteger(INT1, 0x17) // COM_STMT_EXECUTE
            packet.writeInteger(INT4, stmt.getServerStatementId())
            packet.writeInteger(INT1, 0) // flags
            packet.writeInteger(INT4, 1) // iteration count
            packet.writeInteger(INT1, 0) // NULL bitmap
            packet.writeInteger(INT1, 0) // cached parameter types
            packet.writeInteger(INT1, 7)
            packet.writeInteger(INT2, 2025)
            packet.writeInteger(INT1, 1)
            packet.writeInteger(INT1, 2)
            packet.writeInteger(INT3, 0) // hour, minute, second
            packet.writeBytes(STRING_LENENC, "56.780001".getBytes("US-ASCII"))
            packet.writeInteger(INT4, 43)
            connection.getSession().sendCommand(packet, false, 0)
        }
        order_qt_dates "SELECT dt, amount, id FROM prepared_binary_dates"
    }
}
