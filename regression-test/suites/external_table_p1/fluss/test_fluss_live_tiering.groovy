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

// Run against a dedicated cluster with active tiering. The P0 fixtures require tiering to stay stopped.
suite("test_fluss_live_tiering", "p1,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableFlussLiveTieringTest"))) {
        return
    }

    withFlussWriter("fluss_tiering") { writer, catalog ->
        def options = ["table.datalake.enabled": "true", "table.datalake.freshness": "30s",
                       "table.log.ttl": "0ms"]
        def path = writer.create("rotating", true, false, options)
        String table = "${catalog}.fluss.${catalog}_rotating"
        String lake = "${catalog}.fluss.`${catalog}_rotating\$lake`"
        String query = "select id, amount from ${table} order by id"
        String lakeQuery = "select id, amount from ${lake} order by id"
        writer.write(path, [[1, 10], [2, 20], [3, 30]])
        sql "set fluss_union_read_mode = 'disabled'"
        def original = sql(query)
        assertEquals([[1, 10], [2, 20], [3, 30]], original)
        // A physical Paimon snapshot can precede the Fluss coordinator's readable boundary.
        long stop = writer.latest(path)
        awaitUntil(180, 2) { writer.readableOffset(path) == stop }
        assertEquals(original, sql(lakeQuery))

        writer.write(path, [[1, 11], [1, 12], [4, 40]])
        writer.write(path, [[2, 20], [3, 30]], true)
        writer.write(path, [[3, 31]])
        def expected
        boolean sawTail = false
        for (int attempt = 0; attempt < 3; attempt++) {
            // If tiering caught up during the query, make a new tail and try again.
            if (attempt > 0) {
                writer.write(path, [[1, 12 + attempt]])
            }
            stop = writer.latest(path)
            sql "set fluss_union_read_mode = 'disabled'"
            expected = sql(query)
            assertEquals([[1, 12 + attempt], [3, 31], [4, 40]], expected)
            sql "set fluss_union_read_mode = 'required'"
            def plan = sql("explain ${query}").toString()
            assertTrue(plan.contains("unionRead=yes"), plan)
            assertEquals(expected, sql(query))
            if (writer.readableOffset(path) < stop) {
                assertTrue(plan.contains("pkTailRanges=1"), plan)
                sawTail = true
                break
            }
        }
        assertTrue(sawTail, "Tiering overtook every attempt to read a nonempty tail")
        awaitUntil(180, 2) {
            assertEquals(expected, sql(query))
            return writer.readableOffset(path) == stop
        }
        assertEquals(expected, sql(lakeQuery))
        assertEquals(expected, sql(query))
        assertTrue(sql("explain ${query}").toString().contains("pkTailRanges=0"))
    }
}
