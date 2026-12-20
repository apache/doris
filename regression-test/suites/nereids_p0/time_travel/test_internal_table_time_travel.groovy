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


// FOR VERSION AS OF and FOR TIME AS OF on an internal table fail during analysis instead of being ignored,
// which returned the table's current data (#72124).
suite("test_internal_table_time_travel") {
    def tableName = "test_internal_table_time_travel"
    sql """ DROP TABLE IF EXISTS ${tableName} """
    sql """
        CREATE TABLE ${tableName} (k INT, v VARCHAR(16))
        UNIQUE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """ INSERT INTO ${tableName} VALUES (1, 'old') """
    sql """ INSERT INTO ${tableName} VALUES (1, 'new'), (2, 'added') """

    test {
        sql """ SELECT * FROM ${tableName} FOR VERSION AS OF 2 ORDER BY k """
        exception "is not supported on internal table"
    }
    test {
        sql """ SELECT * FROM ${tableName} FOR TIME AS OF '2000-01-01 00:00:00' ORDER BY k """
        exception "is not supported on internal table"
    }
    assertEquals([[1, "new"], [2, "added"]], sql(""" SELECT k, v FROM ${tableName} ORDER BY k """))

    sql """ DROP TABLE IF EXISTS ${tableName} """
}
