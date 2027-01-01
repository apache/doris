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

import java.sql.DriverManager
import java.sql.ResultSet
import java.sql.SQLException

// The backend drops the result of a finished query after result_buffer_cancelled_interval_time
// seconds, even when a slow client is still reading it. A client that goes on reading after that
// must get an error at once, and not wait until the query timeout.
suite("test_mysql_slow_client", "nonConcurrent") {
    def slowClient = new Properties()
    slowClient.setProperty("user", context.config.jdbcUser)
    slowClient.setProperty("password", context.config.jdbcPassword)
    // The first batch must not fit into the socket buffers: the frontend has to wait for the client.
    slowClient.setProperty("tcpRcvBuf", "65536")

    String error = null
    setBeConfigTemporary(["result_buffer_cancelled_interval_time": 1]) {
        // A slow backend may need one of the longer pauses to finish the query and drop its result.
        for (int pauseSeconds : [5, 15, 30]) {
            DriverManager.getConnection(context.config.jdbcUrl, slowClient).withCloseable { connection ->
                connection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)
                        .withCloseable { statement ->
                    statement.execute("SET query_timeout = 60")
                    // The backend sends 32000 rows (32 MB), and then the other 1000, because it does
                    // not merge them into a batch of 32768 rows or more. The frontend waits with the
                    // first batch for the client and has fetched the second one ahead, so it asks for
                    // the end of the result after the pause.
                    statement.execute("SET batch_size = 32000")
                    // Read row by row instead of loading the whole result first.
                    statement.setFetchSize(Integer.MIN_VALUE)
                    def rows = statement.executeQuery(
                            "SELECT number, repeat('a', 1024) FROM numbers('number' = '33000')")
                    assertTrue(rows.next())
                    Thread.sleep(pauseSeconds * 1000)
                    try {
                        while (rows.next()) {
                        }
                    } catch (SQLException e) {
                        error = e.getMessage()
                    }
                }
            }
            if (error != null) {
                break
            }
        }
    }
    logger.info("the slow client got: ${error}")
    assertTrue(error != null && error.contains("no result for this query"),
            "expected an error about the dropped result, got: ${error}")
}
