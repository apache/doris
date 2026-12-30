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

suite("test_spm_join_capture", "spm") {
    sql "SET enable_spm_fallback=false"
    sql "SET enable_spm_rewrite=false"
    sql "SET disable_join_reorder=true"
    sql "DROP TABLE IF EXISTS spm_capture_dim"
    sql "DROP TABLE IF EXISTS spm_capture_facts"
    sql """CREATE TABLE spm_capture_dim (k INT, y INT)
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql """CREATE TABLE spm_capture_facts (k INT, v INT)
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO spm_capture_dim VALUES (1,2001),(2,2001),(3,2002)"
    sql "INSERT INTO spm_capture_facts VALUES (1,11),(2,22),(3,33),(4,44)"

    // The same reassociation would invalidate a hint on either side of the rewrite.
    def pushed = { lower, upper ->
        def steps = sql """EXPLAIN REWRITTEN PLAN PROCESS
            SELECT d.k FROM spm_capture_dim d
            JOIN ${lower} spm_capture_facts f ON f.k=d.k
            JOIN ${upper} ASSERT_ROWS (SELECT DISTINCT y+3 AS hi FROM spm_capture_dim WHERE k=2) u
              ON d.y <= u.hi"""
        steps.any { it[0] == "PUSH_DOWN_JOIN_ON_ASSERT_NUM_ROWS" }
    }
    assertTrue(pushed("", ""))
    assertFalse(pushed("[shuffle]", ""))
    assertFalse(pushed("", "[broadcast]"))
    sql "SET disable_join_reorder=false"

    def check = { String bind, String caller ->
        sql "SET enable_spm_rewrite=true"
        def id = sql("CREATE SESSION BASELINE PLAN \"${bind}\"")[0][0]
        def frozen = sql("SHOW BASELINE PLANS WHERE id = ${id}")[0][4].toString()
        assertTrue(frozen.startsWith("/* SPM_FREEZE_V1 */"), frozen)
        for (String query : [bind, caller].unique()) {
            sql "SET enable_spm_rewrite=false"
            def expected = sql query
            sql "SET enable_spm_rewrite=true"
            assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"))
            assertEquals(expected, sql(query))
        }
        frozen
    }

    // Only the NULL introduced for an omitted ELSE may disappear with the conditional.
    def total = "SELECT SUM(CASE WHEN k>1 THEN v END) AS n FROM spm_capture_facts"
    def aggregate = check(total, total.replace(">1", ">4"))
    assertTrue(aggregate.contains("sum(v)") && aggregate.contains("WHERE (k > _spm_const_var("), aggregate)
    for (String other : ["NULL", "0", "CAST(NULL AS BIGINT)"]) {
        def explicit = total.replace("v END", "v ELSE ${other} END")
        def kept = check(explicit, explicit.replace(">1", ">4"))
        assertTrue(kept.contains("if(") && kept.contains("_spm_const_var(2"), kept)
    }

    // With stable INT branches each side condition is necessary for the original ON.
    def branchJoin = """SELECT f.k,d.k FROM spm_capture_facts f JOIN spm_capture_dim d
        ON CASE WHEN d.k>2 THEN f.k ELSE f.v END=3 ORDER BY f.k,d.k"""
    def extracted = check(branchJoin, branchJoin.replace("=3 ", "=11 "))
    assertTrue(extracted.contains(" ON ") && extracted.contains("WHERE ") && extracted.contains(" OR "), extracted)
    assertEquals(3, extracted.count("_spm_const_var(2"))
    // Both branches of this comparison must retain the common string type on replay.
    def mixedBranches = branchJoin.replace("f.v END=3", "'x' END='1'")
    def mixedPlan = check(mixedBranches, mixedBranches.replace("='1'", "='01'"))
    assertFalse(mixedPlan.contains(" OR "), mixedPlan)

    // A retained cast fixes the type even when the caller supplies a decimal to the ELSE branch.
    def castBranches = branchJoin.replace("f.k ELSE f.v", "CAST(f.k AS BIGINT) ELSE CAST(11 AS BIGINT)")
    def castPlan = check(castBranches, castBranches.replace("11 AS", "3.00 AS"))
    assertTrue(castPlan.contains(" OR ") && castPlan.contains(" ON ") && castPlan.contains(" AS BIGINT)"), castPlan)

    // Extracting the INT branch alone would compare it numerically and remove all rows for '10'.
    def lexical = branchJoin.replace("f.v END=3", "'0' END > '1'")
    assertFalse(check(lexical, lexical.replace("'1'", "'10'")).contains(" OR "))
    // The common DOUBLE type rounds k + 2^53 when k = 1. Integer comparison would lose that row.
    def rounded = branchJoin.replace("f.k ELSE f.v END=3",
            "f.k+9007199254740992 ELSE CAST(f.v AS DOUBLE) END=9007199254740994")
    assertFalse(check(rounded, rounded.replace("=9007199254740994", "=9007199254740992")).contains(" OR "))
    // Both branches start as INT. On replay, casting the entire CASE to text must preserve the new scale.
    def scaled = branchJoin.replace("CASE WHEN", "CAST(CASE WHEN")
            .replace("f.v END=3", "100000 END AS STRING)='2.00'")
    assertFalse(check(scaled, scaled.replace("100000", "100000.00")).contains(" OR "))

    def castUnion = """SELECT i FROM (SELECT CAST(k AS BIGINT) i FROM spm_capture_facts
        UNION ALL SELECT CAST(v AS BIGINT) i FROM spm_capture_facts) a WHERE i>2 ORDER BY i"""
    def pushedFilters = check(castUnion, castUnion.replace("i>2", "i>1"))
    assertEquals(2, pushedFilters.count("WHERE "))

    def oneRow = "SELECT k AS n FROM (SELECT 1 AS k) a WHERE k>2"
    check(oneRow, oneRow.replace("1 AS", "3 AS"))

    // Derive date bounds on the estimation copy only. The caller still supplies the day.
    def byDay = """SELECT k FROM spm_capture_facts
        WHERE DATE(CAST(CONCAT('2024-01-0',CAST(k AS STRING)) AS DATETIME))=DATE '2024-01-01'
        ORDER BY k"""
    def dayPlan = check(byDay, byDay.replace("01-01", "01-03"))
    assertTrue(dayPlan.contains("date(") && dayPlan.contains("_spm_const_var(2"), dayPlan)
    assertFalse(dayPlan.contains("23:59:59"), dayPlan)

    // A branch hint pins its own JOIN, even when both branches broadcast the same table.
    sql "SET enable_spm_rewrite=false"
    def common = { String a, String b ->
        """SELECT f.v FROM spm_capture_facts f JOIN ${a} spm_capture_dim d ON f.k=d.k
           UNION ALL SELECT n.v FROM spm_capture_nullable n JOIN ${b} spm_capture_dim d ON n.k=d.k
           ORDER BY v"""
    }
    def merged = { String a, String b ->
        def steps = sql "EXPLAIN REWRITTEN PLAN PROCESS ${common(a, b)}"
        steps.any { it[0] == "PULL_UP_JOIN_FROM_UNION_ALL" }
    }

    // k=3 has a stored NULL, k=4 has a NULL-extended row.
    sql "DROP TABLE IF EXISTS spm_capture_nullable"
    sql """CREATE TABLE spm_capture_nullable (k INT, v INT)
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO spm_capture_nullable VALUES (1,5),(2,0),(3,NULL)"
    assertTrue(merged("", ""))
    assertFalse(merged("", "[broadcast]"))
    assertFalse(merged("[shuffle]", ""))
    assertFalse(merged("[broadcast]", "[broadcast]"))
    assertFalse(merged("[broadcast]", "[shuffle]"))

    def leftJoin = """SELECT a.k FROM spm_capture_facts a
        LEFT JOIN spm_capture_nullable b ON a.k=b.k"""
    def filtered = { String predicate -> "${leftJoin} WHERE ${predicate} ORDER BY a.k" }
    def optional = check(filtered("COALESCE(b.v,0)>1"), filtered("COALESCE(b.v,2)>1"))
    assertTrue(optional.contains("OUTER JOIN"), optional)
    assertEquals(2, optional.count("_spm_const_var("))
    // The comparison rejects NULL for every binding, so it subsumes the explicit check.
    def redundant = check(filtered("b.v IS NOT NULL AND b.v>1"), filtered("b.v IS NOT NULL AND b.v>0"))
    assertFalse(redundant.contains(" IS NULL"), redundant)
    def independent = check(filtered("b.v IS NOT NULL AND COALESCE(b.v,0)>1"),
            filtered("b.v IS NOT NULL AND COALESCE(b.v,2)>1"))
    assertTrue(independent.contains(" IS NULL"), independent)

    // At capture COALESCE is non-nullable because of k. At replay 200 widens its
    // result to SMALLINT, and the explicit narrowing cast produces NULL for k=2.
    sql "DROP TABLE IF EXISTS spm_capture_narrow"
    sql """CREATE TABLE spm_capture_narrow (k TINYINT NOT NULL, v TINYINT NULL)
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO spm_capture_narrow VALUES (1,2),(2,NULL),(3,3)"
    def narrow = "CAST(COALESCE(v,1,k) AS TINYINT)"
    def limited = """SELECT k,x FROM (
        SELECT k, ${narrow} AS x FROM spm_capture_narrow ORDER BY k LIMIT 2
    ) s WHERE x IS NOT NULL ORDER BY k"""
    def having = """SELECT k,MAX(${narrow}) AS x FROM spm_capture_narrow
        GROUP BY k HAVING x IS NOT NULL ORDER BY k"""
    for (String query : [limited, having]) {
        def preserved = check(query, query.replace("v,1,k", "v,200,k"))
        assertTrue(preserved.contains(" IS NULL"), preserved)
    }
    for (String condition : ["b.v>1", "b.v+1>a.k", "b.v BETWEEN 1 AND 9", "ABS(b.v)>1"]) {
        def strict = check(filtered(condition), filtered(condition.replace("1", "6")))
        assertFalse(strict.contains("OUTER JOIN"), strict)
        assertFalse(strict.contains(" IS NULL"), strict)
    }
    def byColumn = check(filtered("ABS(b.v)>a.k"), filtered("ABS(b.v)>a.k"))
    assertFalse(byColumn.contains("OUTER JOIN"), byColumn)
    def disjunction = check(filtered("b.v>1 OR b.v IS NULL"), filtered("b.v>6 OR b.v IS NULL"))
    assertTrue(disjunction.contains("OUTER JOIN"), disjunction)
    def guarded = check(filtered("b.v<=>1"), filtered("b.v<=>2"))
    assertTrue(guarded.contains("OUTER JOIN"), guarded)

    def grouped = """SELECT y,k,SUM(v) AS total FROM spm_capture_dim
        JOIN spm_capture_facts USING(k) WHERE y=2001 GROUP BY y,k ORDER BY k"""
    def plan = check(grouped, grouped.replace("2001", "2002"))
    assertTrue(plan.contains("CAST(_spm_const_var(1, 'INT') AS INT)"), plan)
    assertTrue(plan.count("_spm_const_var(1, 'INT')") >= 2, plan)

    def window = """SELECT y,RANK() OVER (PARTITION BY y ORDER BY SUM(k)) AS r
        FROM spm_capture_dim GROUP BY y ORDER BY y"""
    assertFalse(check(window, window).contains("rank()"))
    def multiple = window.replace("GROUP BY y ORDER BY y", "GROUP BY y,k ORDER BY y,r")
    assertTrue(check(multiple, multiple).contains("rank()"))

    def bound = """SELECT f.k FROM spm_capture_facts f JOIN spm_capture_dim d ON f.k=d.k
        WHERE f.k>9-8 ORDER BY f.k"""
    plan = check(bound, bound.replace("9-8", "10-8"))
    assertEquals(2, plan.count("_spm_const_var(1,"))
    assertEquals(2, plan.count("_spm_const_var(2,"))
    // The join copies a complete predicate, with the same marker on each input.
    def keys = """SELECT f.k FROM spm_capture_facts f JOIN spm_capture_dim d ON f.k=d.k
        WHERE f.k IN (1,3) ORDER BY f.k"""
    plan = check(keys, keys.replace("(1,3)", "(2,NULL)"))
    assertEquals(2, plan.count("_spm_const_list(1,"))

    def maximum = """SELECT f.k FROM spm_capture_facts f JOIN
        (SELECT MAX(k) AS x FROM spm_capture_dim WHERE k>1 GROUP BY y) d
        ON f.k=d.x ORDER BY f.k"""
    plan = check(maximum, maximum.replace("k>1", "k>3"))
    assertEquals(2, plan.count("_spm_const_var(1, 'INT')"))

    sql "DROP TABLE IF EXISTS spm_capture_strings"
    sql """CREATE TABLE spm_capture_strings (k INT, s VARCHAR(20))
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO spm_capture_strings VALUES (1,'abc'),(2,'b'),(3,NULL)"
    def pattern = """SELECT a.k FROM spm_capture_strings a JOIN spm_capture_strings b ON a.s=b.s
        WHERE a.s LIKE 'a%' ORDER BY a.k"""
    plan = check(pattern, pattern.replace("'a%'", "'b%'"))
    assertEquals(2, plan.count("_spm_const_var(1"))

    // Rebinding to DOUBLE must not turn the exact BIGINT comparison into x > DOUBLE.
    sql "DROP TABLE IF EXISTS spm_capture_big"
    sql """CREATE TABLE spm_capture_big (k INT, x BIGINT, y BIGINT)
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql """INSERT INTO spm_capture_big VALUES
           (1,9007199254740993,9007199254740992),(2,9007199254740994,9007199254740992)"""
    def exact = "SELECT k FROM spm_capture_big WHERE x>y AND y=9007199254740992 ORDER BY k"
    plan = check(exact, exact.replace("9007199254740992", "9007199254740992.0000000000000000000000001"))
    assertEquals(1, plan.count("_spm_const_var(1"))

    sql "SET enable_strict_cast=false"
    def nullable = """SELECT x FROM (SELECT CAST('1' AS INT) AS x UNION ALL SELECT 3) u
        WHERE x IS NULL ORDER BY x"""
    check(nullable, nullable.replace("'1'", "'abc'"))

    for (String op : ["UNION ALL", "INTERSECT", "EXCEPT"]) {
        def range = """SELECT k FROM (SELECT k FROM spm_capture_facts ${op}
            SELECT k FROM spm_capture_dim) u WHERE k>1 ORDER BY k"""
        plan = check(range, range.replace("k>1", "k>2"))
        assertEquals(2, plan.count("_spm_const_var(1,"))
    }

    def years = """SELECT k,y FROM (SELECT k,y FROM spm_capture_dim
        UNION ALL SELECT k,y FROM spm_capture_dim) u
        WHERE y=2001 OR y=2001-1 ORDER BY k"""
    plan = check(years, years.replace("2001", "2002"))
    assertEquals(2, plan.count("_spm_const_var(1, 'INT')"))
    assertEquals(2, plan.count("_spm_const_var(2, 'INT')"))

    // The set operation converts k to STRING. Comparing k to '01' before alignment would match 1.
    def mixed = """SELECT x FROM (SELECT k AS x FROM spm_capture_dim UNION ALL
        SELECT CAST(v AS STRING) AS x FROM spm_capture_facts) u WHERE x='01' ORDER BY x"""
    plan = check(mixed, mixed.replace("'01'", "'1'"))
    assertEquals(1, plan.count("WHERE"))
    assertTrue(plan.indexOf("WHERE") > plan.indexOf("UNION ALL"), plan)

    def union = """(SELECT k FROM spm_capture_facts UNION ALL
        SELECT f.k FROM spm_capture_dim d LEFT JOIN spm_capture_facts f ON d.k=f.k) u"""
    def unionJoin = "SELECT k FROM ${union} JOIN spm_capture_dim x USING(k) ORDER BY k"
    assertFalse(check(unionJoin, unionJoin).contains("OUTER JOIN"))

    // Comma joins are still a chain of CROSS JOINs when the necessary filter is inferred.
    def nested = """SELECT u.k FROM ${union}, spm_capture_facts z, spm_capture_dim x
        WHERE u.k=z.k AND u.k=x.k ORDER BY u.k"""
    assertFalse(check(nested, nested).contains("OUTER JOIN"))

    def conditional = """SELECT y,SUM(CASE WHEN y=2001 THEN v ELSE NULL END) AS total
        FROM spm_capture_dim d JOIN spm_capture_facts f ON d.k=f.k GROUP BY y ORDER BY y"""
    assertTrue(check(conditional, conditional.replace("2001", "2002")).contains("_spm_const_var(2)"))
}
