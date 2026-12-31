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

suite("test_spm_filter_estimation", "spm") {
    sql "SET enable_sql_cache=false"
    sql "SET hot_value_threshold=0.1"
    sql "DROP TABLE IF EXISTS spm_est_f"
    sql "DROP TABLE IF EXISTS spm_est_a"
    sql "DROP TABLE IF EXISTS spm_est_b"
    sql """CREATE TABLE spm_est_f(k INT NOT NULL, aid INT NOT NULL, bid INT NOT NULL)
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 3 PROPERTIES('replication_num'='1')"""
    sql """CREATE TABLE spm_est_a(k INT NOT NULL, x INT NOT NULL, flag INT NOT NULL)
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 3 PROPERTIES('replication_num'='1')"""
    sql """CREATE TABLE spm_est_b(k INT NOT NULL, y INT NOT NULL)
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 3 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO spm_est_f SELECT number, number%10000, (number*37+floor(number/10000))%10000
           FROM numbers("number"="100000")"""
    sql """INSERT INTO spm_est_a SELECT number, number, if(number<9000,1,number)
           FROM numbers("number"="10000")"""
    sql """INSERT INTO spm_est_b SELECT number, number FROM numbers("number"="10000")"""
    sql "ANALYZE TABLE spm_est_f WITH SYNC"
    sql "ANALYZE TABLE spm_est_b WITH SYNC"
    sql "ANALYZE TABLE spm_est_a WITH SYNC WITH HOT VALUE"

    String query = "SELECT count(*) AS n FROM spm_est_f f JOIN spm_est_a a ON f.aid=a.k " +
            "JOIN spm_est_b b ON f.bid=b.k WHERE a.flag=1 AND b.y<500"
    // The cold estimate (1/NDV) favors joining a first. A hot value covering 90% favors b.
    def checkInnerJoin = { String statement, String key ->
        def joins = sql("EXPLAIN OPTIMIZED PLAN ${statement}").findAll { it[0].contains("PhysicalHashJoin") }
        assertEquals(2, joins.size())
        assertTrue(joins.last()[0].contains(key + "#"), joins.toString())
    }
    sql "SET enable_spm_rewrite=false"
    checkInnerJoin(query, "bid")
    sql "SET enable_spm_rewrite=true"
    def id = sql("""CREATE SESSION BASELINE PLAN "${query}" """)[0][0]
    try {
        String plan = sql("SHOW BASELINE PLANS WHERE id=${id}")[0][4]
        assertTrue(plan.startsWith("/* SPM_FREEZE_V1 */"), plan)
        assertTrue(plan.contains("flag = _spm_const_var("), plan)
        checkInnerJoin(query, "bid")
        String cold = query.replace("flag=1 ", "flag=9020 ")
        for (String caller : [query, cold]) {
            explain {
                sql caller
                contains "SPM baseline hit: id=${id},"
            }
        }
        qt_hot query
        qt_cold cold
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    // Capture must cost the narrow side first, but replay must still evaluate the caller's function.
    String prefix = query.substring(0, query.indexOf("WHERE")) + "WHERE "
    def verify = { String original, String changed, List<String> fragments, boolean checkOrder,
                   String joinKey = "aid", List<String> excluded = [] ->
        sql "SET enable_spm_rewrite=false"
        def direct = [original, changed].collect { sql it }
        if (checkOrder) {
            checkInnerJoin(original, joinKey)
        }
        sql "SET enable_spm_rewrite=true"
        def baseline = sql("""CREATE SESSION BASELINE PLAN "${original}" """)[0][0]
        try {
            String frozen = sql("SHOW BASELINE PLANS WHERE id=${baseline}")[0][4]
            assertTrue(frozen.startsWith("/* SPM_FREEZE_V1 */"), frozen)
            fragments.each { assertTrue(frozen.toLowerCase().contains(it), frozen) }
            excluded.each { assertFalse(frozen.toLowerCase().contains(it), frozen) }
            if (checkOrder) {
                checkInnerJoin(original, joinKey)
            }
            [original, changed].eachWithIndex { caller, idx ->
                explain {
                    sql caller
                    contains "SPM baseline hit: id=${baseline},"
                }
                assertEquals(direct[idx], sql(caller))
            }
        } finally {
            sql "DROP BASELINE PLAN ${baseline}"
        }
    }
    // Normalize a parameter on the left without folding it or using the creation value for replay.
    verify(prefix + "100>a.k AND b.y<500", prefix + "2000>a.k AND b.y<5",
            ["k < _spm_const_var(1,", "aid < _spm_const_var(1,"], true, "bid")
    verify("SELECT count(*) FROM spm_est_a WHERE 10+20<x",
            "SELECT count(*) FROM spm_est_a WHERE 10+30<x",
            ["x > (", "_spm_const_var(1,", "_spm_const_var(2,"], false)
    verify(prefix + "a.x<abs(-20) AND b.y<500", prefix + "a.x<abs(-200) AND b.y<5",
            ["abs(_spm_const_var("], true)
    // Q34: two equal bounds at capture have distinct identities when the inner bound changes.
    verify(prefix + "a.x<100 AND CASE WHEN a.x<100 THEN a.x ELSE NULL END<20 AND b.y<500",
            prefix + "a.x<100 AND CASE WHEN a.x<5 THEN a.x ELSE NULL END<20 AND b.y<500",
            ["if(", "_spm_const_var(1,", "_spm_const_var(2,"], true)
    // The copy of a.k<100 prunes f before the first join. Both predicates must use the same new value.
    verify(prefix + "a.k<100 AND b.y<500", prefix + "a.k<2000 AND b.y<500",
            ["aid < _spm_const_var(1,", "k < _spm_const_var(1,"], true, "bid")
    verify(prefix + "CAST(a.x AS INT)<20 AND b.y<500", prefix + "CAST(a.x AS INT)<200 AND b.y<50",
            ["cast(x as int) < _spm_const_var(1,"], true)
    // The two bounds coincide at creation but separate on replay. Only estimation can factor them out.
    verify(prefix + "(a.x=1 AND a.flag<20 OR a.x=2 AND a.flag<20) AND b.y<500",
            prefix + "(a.x=1 AND a.flag<1 OR a.x=2 AND a.flag<2) AND b.y<500",
            ["flag < _spm_const_var(2,", "flag < _spm_const_var(4,", " or "], true)
    verify(prefix + "(a.x<10 AND b.y<20) OR (a.x>9990 AND b.y>9950)",
            prefix + "(a.x<200 AND b.y<150) OR (a.x>9000 AND b.y>9900)",
            ["_spm_const_var(1", "_spm_const_var(4"], true)
    // Reversing the tighter bound catches accidental removal of a marker in the frozen predicate.
    verify("SELECT count(*) FROM spm_est_a WHERE x<9000 AND x<10",
            "SELECT count(*) FROM spm_est_a WHERE x<5 AND x<1000",
            ["_spm_const_var(1", "_spm_const_var(2"], false)
    verify("SELECT count(*) FROM spm_est_a WHERE cast(x AS STRING) LIKE '12'",
            "SELECT count(*) FROM spm_est_a WHERE cast(x AS STRING) LIKE '12%'",
            ["like _spm_const_var("], false)

    verify(prefix + "a.x+1+2<23 AND b.y<500", prefix + "a.x+3+4<30 AND b.y<500",
            ["_spm_const_var(1", "_spm_const_var(2", "_spm_const_var(3"], true)
    verify("SELECT count(*) FROM spm_est_a WHERE x<1.5",
            "SELECT count(*) FROM spm_est_a WHERE x<2.5", ["x < _spm_const_var("], false)

    verify("SELECT count(*) FROM spm_est_a WHERE x<9000.5 AND x<1.5",
            "SELECT count(*) FROM spm_est_a WHERE x<2.5 AND x<9000.5",
            ["_spm_const_var(1", "_spm_const_var(2"], false)

    String window = "SELECT count(*) FROM (SELECT aid, row_number() OVER " +
            "(PARTITION BY aid ORDER BY k) rn FROM spm_est_f) u WHERE "
    verify(window + "aid<100 AND rn>2", window + "aid<10 AND rn>4",
            ["row_number()", "where (aid < _spm_const_var(1", "where (rn > _spm_const_var(2"], false)
    String outer = "SELECT count(*), count(a.k) FROM spm_est_f f LEFT JOIN spm_est_a a " +
            "ON f.aid=a.k AND a.x>"
    verify(outer + "10", outer + "9000", ["left outer join", "where (x > _spm_const_var("], false)
    String leftJoin = "SELECT count(*) FROM spm_est_f f LEFT JOIN spm_est_a a ON f.aid=a.k "
    verify(leftJoin + "WHERE a.x>200", leftJoin + "WHERE a.x>500",
            ["inner join", "x > _spm_const_var(1,"], false)
    // Q93: the upper equality rules out every null-extended row, in either WHERE or ON.
    for (String suffix : [", spm_est_b b WHERE a.x=b.k AND ", "JOIN spm_est_b b ON a.x=b.k WHERE "]) {
        verify(leftJoin + suffix + "b.y<10", leftJoin + suffix + "b.y<100",
                ["inner join", "_spm_const_var(1,"], false, "aid", ["outer join", "is null"])
    }
    String nullableKey = leftJoin + "AND a.k>50 JOIN spm_est_b b ON coalesce(a.x,0)=b.k WHERE "
    verify(nullableKey + "b.y<10", nullableKey + "b.y<100", ["outer join", "coalesce("], false)
    // The creation value rejects unmatched rows. A different fallback must be able to keep them.
    verify(leftJoin + "AND a.k>200 WHERE coalesce(a.x,-1)>0",
            leftJoin + "AND a.k>100 WHERE coalesce(a.x,1)>0",
            ["left outer join", "coalesce("], false)
    verify(leftJoin + "WHERE f.aid<100", leftJoin + "WHERE f.aid<2000",
            ["left outer join", "aid < _spm_const_var(1,", "k < _spm_const_var(1,"], false)
    // Pushing the only ON predicate leaves a match-all join. An empty right input still emits left rows.
    String onlyRight = "SELECT count(*), count(a.k) FROM spm_est_f f LEFT JOIN spm_est_a a ON a.x<"
    verify(onlyRight + "2 WHERE f.k<4", onlyRight + "0 WHERE f.k<4",
            ["left outer join", "where (x < _spm_const_var(", " on true"], false)
    String schema = "SELECT table_name FROM information_schema.tables WHERE table_schema=database() " +
            "AND table_name="
    verify(schema + "'spm_est_a'", schema + "'spm_est_b'", ["_spm_const_var("], false)
}
