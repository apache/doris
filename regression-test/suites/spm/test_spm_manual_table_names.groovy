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

suite("test_spm_manual_table_names", "spm") {
    sql "DROP TABLE IF EXISTS spm_manual_names"
    sql """CREATE TABLE spm_manual_names (k INT) DUPLICATE KEY(k)
           DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO spm_manual_names VALUES (1),(2),(3)"
    sql "SET enable_spm_rewrite=true"

    String db = sql("SELECT database()")[0][0].toString()
    String fullName = "internal.${db}.spm_manual_names"
    String bind = "SELECT k FROM spm_manual_names WHERE k>0 ORDER BY k LIMIT 2"
    String plan = "SELECT /*+ ORDERED */ k FROM ${fullName} WHERE k>0 ORDER BY k LIMIT 2"
    def id = sql("""CREATE SESSION BASELINE PLAN "${bind}" WITH "${plan}" """)[0][0]
    String frozen = sql("SHOW BASELINE PLANS WHERE id = ${id}")[0][4]
    assertTrue(frozen.startsWith("/* SPM_FREEZE_V1 */"), frozen)
    assertTrue(frozen.contains(fullName), frozen)

    for (String name : ["spm_manual_names", "${db}.spm_manual_names", fullName]) {
        explain {
            sql "SELECT k FROM ${name} WHERE k>1 ORDER BY k LIMIT 3"
            contains "SPM baseline hit: id=${id},"
        }
    }
    qt_page "SELECT k FROM ${db}.spm_manual_names WHERE k>1 ORDER BY k LIMIT 3"

    // A visible CTE and the base table have the same short name but different rows.
    String cte = "WITH spm_manual_names AS (SELECT k FROM ${fullName} WHERE k=1) SELECT k FROM "
    test {
        sql """CREATE SESSION BASELINE PLAN "${cte}spm_manual_names" WITH "${cte}${fullName}" """
        exception "the scanned table differs"
    }
}
