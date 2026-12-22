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

suite("test_rowstore_struct_evolution", "p0") {
    def tbl = "rowstore_struct_evolution"
    sql "DROP TABLE IF EXISTS ${tbl}"
    sql """CREATE TABLE ${tbl} (k INT NOT NULL, s STRUCT<a:INT>, v STRING)
        UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num'='1', 'enable_unique_key_merge_on_write'='true',
                    'light_schema_change'='true', 'store_row_column'='true',
                    'disable_auto_compaction'='true')"""
    sql "SET enable_short_circuit_query=true"
    sql "SET enable_sql_cache=false"
    sql "INSERT INTO ${tbl} VALUES (1, NAMED_STRUCT('a', 7), 'old')"
    explain {
        sql "SELECT length(v) FROM ${tbl} WHERE k=1"
        contains "SHORT-CIRCUIT"
    }
    // Warm the old row-store blob before a new field changes the positional layout.
    assertEquals(3, sql("SELECT length(v) FROM ${tbl} WHERE k=1")[0][0])
    sql "ALTER TABLE ${tbl} MODIFY COLUMN s STRUCT<a:INT,b:STRING>"
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName='${tbl}' ORDER BY JobId DESC LIMIT 1"
        time 600
    }
    def projection = "SELECT struct_element(s, 'a'), struct_element(s, 'b') FROM ${tbl} WHERE k="
    explain {
        sql "${projection}1"
        notContains "SHORT-CIRCUIT"
    }
    assertEquals([[7, null]], sql("${projection}1"))
    sql "INSERT INTO ${tbl} VALUES (2, NAMED_STRUCT('a', 8, 'b', 'bee'), 'new')"
    [true, false].each { prune ->
        sql "SET enable_prune_nested_column=${prune}"
        if (prune) {
            // Reading both children would keep the old struct layout even with pruning enabled.
            qt_pruned_old "SELECT struct_element(s, 'b') FROM ${tbl} WHERE k=1"
            qt_pruned_new "SELECT struct_element(s, 'b') FROM ${tbl} WHERE k=2"
        }
        assertEquals([[7, null]], sql("${projection}1"))
        assertEquals([[8, "bee"]], sql("${projection}2"))
    }
    def url = getServerPrepareJdbcUrl(context.config.jdbcUrl, context.dbName, false)
    connect(context.config.jdbcUser, context.config.jdbcPassword, url) {
        sql "SET enable_short_circuit_query=true"
        def statement = prepareStatement("${projection}?")
        try {
            assertEquals(com.mysql.cj.jdbc.ServerPreparedStatement, statement.class)
            [[1, 7, null], [2, 8, "bee"], [1, 7, null]].each { row ->
                statement.setInt(1, row[0])
                statement.executeQuery().withCloseable { result ->
                    assertTrue(result.next())
                    assertEquals(row[1], result.getInt(1))
                    assertEquals(row[2], result.getString(2))
                    assertTrue(!result.next())
                }
            }
        } finally {
            statement.close()
        }
    }
}
