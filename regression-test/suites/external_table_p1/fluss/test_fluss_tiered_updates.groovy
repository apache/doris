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


suite("test_fluss_tiered_updates", "p1,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableFlussLiveTieringTest"))) {
        return
    }

    withFlussWriter("fluss_merge") { writer, catalog ->
        def options = ["table.datalake.enabled": "true", "table.datalake.freshness": "30s",
                       "table.log.ttl": "0ms"]
        def values = [FIRST_ROW: 10, VERSIONED: 30, AGGREGATION: 60]
        def paths = values.collectEntries { engine, amount ->
            [(engine): writer.create(engine.toLowerCase(Locale.ROOT), true, false, options, 1, engine)]
        }
        paths.partial = writer.create("partial", true, false, options)
        paths.each { name, path -> writer.write(path, [[1, 10], [3, 9]]) }
        def waitForLake = {
            def ends = paths.values().collectEntries { [(it): writer.latest(it)] }
            awaitUntil(240, 2) { ends.every { path, end -> writer.readableOffset(path) == end } }
        }
        waitForLake()
        def results = [:]
        def checkTail = { path, projection, Closure change ->
            String table = "${catalog}.fluss.${path.tableName}"
            String query = "select ${projection} from ${table} order by id"
            for (int attempt = 0; attempt < 3; attempt++) {
                // Require the entire change to stay in the tail through SELECT. If tiering
                // overtakes the read, repeat the update on the original lake key.
                long before = writer.latest(path)
                def expected = change(attempt)
                long end = writer.latest(path)
                assertTrue(end > before)
                sql "set fluss_union_read_mode = 'disabled'"
                assertEquals(expected, sql(query))
                sql "set fluss_union_read_mode = 'required'"
                def plan = sql("explain ${query}").toString()
                assertTrue(plan.contains("unionRead=yes"), plan)
                assertEquals(expected, sql(query))
                if (writer.readableOffset(path) <= before) {
                    assertTrue(plan.contains("pkTailRanges=1"), plan)
                    results[path] = [projection, expected]
                    return
                }
            }
            throw new AssertionError("Tiering overtook every tail read for ${path}")
        }
        def partial = paths.partial
        writer.addColumn(partial)
        sql "refresh catalog ${catalog}"
        checkTail(partial, "id, amount, extra") { attempt ->
            writer.write(partial, [[1, null, 42 + attempt]], false, ["id", "extra"])
            return [[1, 10, 42 + attempt], [3, 9, null]]
        }
        values.each { engine, amount ->
            def path = paths[engine]
            def added = []
            checkTail(path, "id, amount") { attempt ->
                // Even FIRST_ROW, which ignores the existing key, needs a nonempty tail.
                def fresh = [attempt == 0 ? 2 : 3 + attempt, 7]
                added.add(fresh)
                int high = engine == "VERSIONED" ? 30 + attempt : 30
                writer.write(path, [[1, high], [1, 20], fresh])
                int result = amount + (engine == "AGGREGATION" ? attempt * 50 :
                        engine == "VERSIONED" ? attempt : 0)
                def expected = ([[1, result], [3, 9]] + added).sort { it[0] }
                assertEquals(expected, writer.lookup(path, 1..(3 + attempt)))
                return expected
            }
        }
        waitForLake()
        assertEquals(paths.size(), results.size())
        results.each { path, result ->
            def (projection, expected) = result
            String lake = "${catalog}.fluss.`${path.tableName}\$lake`"
            String query = "select ${projection} from ${catalog}.fluss.${path.tableName} order by id"
            assertEquals(expected, sql("select ${projection} from ${lake} order by id"))
            assertEquals(expected, sql(query))
            assertTrue(sql("explain ${query}").toString().contains("pkTailRanges=0"))
        }
    }
}
