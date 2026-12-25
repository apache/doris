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

// Requires local log retention with active segment rolling and remote log storage disabled.
suite("test_fluss_log_retention", "p1,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableFlussRetentionTest"))) {
        return
    }
    withFlussWriter("fluss_retention") { writer, catalog ->
        def path = writer.create("expires", false)
        String query = "select id, amount from ${catalog}.fluss.${catalog}_expires order by id"
        writer.write(path, [[1, 10], [2, 20]])
        def original = sql(query)
        assertEquals(2, original.size())
        // Start expiration only after the first scan has completed, including cold JVM startup.
        writer.setRetention(path, "5s")
        awaitUntil(90) { writer.earliest(path) >= 2 }
        assertTrue(sql(query).isEmpty())
        writer.setRetention(path, "1h")
        writer.write(path, [[3, 30]])
        def retained = sql(query)
        assertEquals(1, retained.size())
        assertEquals(3, retained[0][0])
    }
}
