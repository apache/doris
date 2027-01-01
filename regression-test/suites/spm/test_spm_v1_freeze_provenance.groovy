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

import org.apache.doris.regression.util.JdbcUtils

suite("test_spm_v1_freeze_provenance", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_v1_provenance"
    sql """CREATE TABLE spm_v1_provenance(k INT,v INT,s VARCHAR(20))
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_v1_provenance VALUES (1,10,'a'),(2,20,'b'),(3,30,NULL)"

    def checkRowsAndTypes = { String query ->
        def (actual, meta) = JdbcUtils.executeToList(context.getConnection(), query)
        sql "SET enable_spm_rewrite=false"
        try {
            def (expected, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), query)
            assertEquals(expected, actual)
            assertEquals(nativeMeta.getColumnCount(), meta.getColumnCount())
            for (int c = 1; c <= meta.getColumnCount(); c++) {
                assertEquals(nativeMeta.getColumnLabel(c), meta.getColumnLabel(c))
                assertEquals(nativeMeta.getColumnTypeName(c), meta.getColumnTypeName(c))
                assertEquals(nativeMeta.getPrecision(c), meta.getPrecision(c))
                assertEquals(nativeMeta.getScale(c), meta.getScale(c))
            }
        } finally {
            sql "SET enable_spm_rewrite=true"
        }
    }
    def verify = { String bind, List<String> hits, List<String> misses, String plan = null ->
        String withPlan = plan == null ? "" : ' WITH "' + plan + '"'
        def id = sql('CREATE SESSION BASELINE PLAN "' + bind + '"' + withPlan)[0][0]
        try {
            def stored = sql("SHOW BASELINE PLANS WHERE scope='SESSION'").find {
                it[0].toString() == id.toString()
            }[4].toString()
            assertTrue(stored.startsWith("/* SPM_FREEZE_V1 */"), stored)
            ([bind] + hits).each { query ->
                assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"),
                        query + "\n" + stored)
                checkRowsAndTypes(query)
            }
            misses.each { query ->
                assertFalse(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
                checkRowsAndTypes(query)
            }
            return stored
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }

    // Capture at UTC, then check both a rebound epoch and a column in a fractional-offset zone.
    String minuteZone = sql("SELECT @@time_zone")[0][0]
    try {
        sql "SET time_zone='+00:00'"
        String minute = "SELECT MINUTE(FROM_UNIXTIME(0)) AS m"
        String east = "SELECT /*+ SET_VAR(time_zone='+05:30') */ "
        String west = "SELECT /*+ SET_VAR(time_zone='-03:30') */ "
        String shifted = minute.replace("SELECT ", east)
        String storedMinute = verify(minute, [shifted, shifted.replace("(0)", "(1860)"),
                minute.replace("SELECT ", west)], [])
        assertTrue(storedMinute.contains("from_unixtime(_spm_const_var("), storedMinute)
        assertFalse(storedMinute.contains("minute_from_unixtime("), storedMinute)
        String column = "SELECT k,MINUTE(FROM_UNIXTIME(k)) AS m FROM spm_v1_provenance ORDER BY k"
        String columnPlan = verify(column, [column.replace("SELECT ", east)], [])
        assertFalse(columnPlan.contains("minute_from_unixtime("), columnPlan)
        sql "SET time_zone='+05:45'"
        qt_epoch_minutes "SELECT k,MINUTE(FROM_UNIXTIME(k)),MINUTE(FROM_UNIXTIME(1860)) FROM spm_v1_provenance ORDER BY k"
    } finally {
        sql "SET time_zone='${minuteZone}'"
    }

    // Both sides of a MARK equality can be row-independent. Keep the key in the frozen predicate.
    for (String op : ["IN", "NOT IN"]) {
        String mark = "SELECT k,1 ${op} (SELECT k FROM spm_v1_provenance UNION ALL SELECT NULL) AS m " +
                "FROM spm_v1_provenance ORDER BY k"
        String storedMark = verify(mark, [mark.replace(",1 ", ",4 ")], [])
        assertTrue(storedMark.contains("MARK_CONDITION("), storedMark)
        String list = "SELECT k,k ${op} (1,2,3) AS m FROM spm_v1_provenance ORDER BY k"
        verify(list, [list.replace("1,2,3", "2,3,NULL")], [])
    }
    String markBuild = "SELECT a.k,m FROM spm_v1_provenance a LEFT SEMI MARK JOIN spm_v1_provenance b " +
            "MARK_CONDITION(a.k=1) MARK_SLOT m ON TRUE ORDER BY a.k"
    verify(markBuild, [markBuild.replace("a.k=1", "a.k=2")], [])
    String scalar = "SELECT k FROM spm_v1_provenance WHERE k=(SELECT 1)"
    String scalarPlan = verify(scalar, [scalar.replace("SELECT 1", "SELECT 2")], [])
    assertFalse(scalarPlan.contains(" JOIN"), scalarPlan)
    String count = "SELECT COUNT(NULL) AS n,ABS(1) AS x,SUM(v) AS total FROM spm_v1_provenance"
    for (String suffix : ["", " WHERE k>3", " GROUP BY k ORDER BY k"]) {
        verify(count + suffix, [count.replace("ABS(1)", "ABS(2)") + suffix], [])
    }

    // The scale and array index stay fixed. Converting them in non-strict mode
    // must not prevent substitution of the separate value or array.
    for (String scale : ["CAST('1' AS INT)", "CAST(1.0 AS INT)", "CAST('1' AS LARGEINT)"]) {
        String roundedValue = "SELECT ROUND(1.258,${scale}) AS v"
        String scalePlan = verify(roundedValue, [roundedValue.replace("1.258", "2.456")],
                [roundedValue.replace(scale, scale.replace("1", "2"))])
        assertTrue(scalePlan.contains("round(_spm_const_var(1), CAST(1 AS INT))"), scalePlan)
    }
    for (String index : ["CAST(1.0 AS INT)", "CAST('1' AS LARGEINT)", "CAST('bad' AS INT)",
                         "CAST('2147483648' AS INT)", "CAST(DATE '2024-01-01' AS INT)"]) {
        String lookup = "SELECT element_at([11,22],${index}) AS v"
        verify(lookup, [lookup.replace("11,22", "33,44")], [lookup.replace(index, "2")])
    }
    // Keep the selector fixed but exercise in-bounds indexes 1 and 2, so a stale result is visible.
    for (String target : ["INT", "BIGINT", "LARGEINT"]) {
        String index = "CAST(DATE '2024-01-01' AS ${target}) % 100"
        String lookup = "SELECT element_at([11,22],${index}) AS v"
        verify(lookup, [lookup.replace("11,22", "33,44")], [lookup.replace("2024-01-01", "2024-01-02")])
        String scale = "SELECT ROUND(1.258,${index}) AS v"
        verify(scale, [scale.replace("1.258", "2.456")], [scale.replace("2024-01-01", "2024-01-02")])
        String projection = "SELECT CAST(DATE '2024-01-01' AS ${target}) AS v"
        verify(projection, [projection.replace("2024-01-01", "2024-01-02")], [])
    }
    for (String target : ["BIGINT", "LARGEINT"]) {
        String selector = "CAST(TIMESTAMP '2024-02-29 13:14:01.987654' AS ${target}) % 100"
        String lookup = "SELECT element_at([11,22],${selector}) AS v"
        verify(lookup, [lookup.replace("11,22", "33,44")], [lookup.replace("13:14:01", "13:14:02")])
    }
    // TIME(p) must round-trip through the frozen SQL, including subsecond precision.
    for (String op : ["CAST", "TRY_CAST"]) {
        String time = "SELECT CAST(${op}('00:00:01.123456' AS TIME(6)) AS BIGINT) AS v"
        String stored = verify(time, [time.replace("01.123456", "02.123456")], [])
        assertTrue(stored.contains(" AS TIME(6)"), stored)
    }
    for (String source : ["JSON", "VARIANT", "TIME(6)"]) {
        for (String target : ["BIGINT", "LARGEINT"]) {
            String typedNull = "SELECT element_at([11,22],CAST(CAST(NULL AS ${source}) AS ${target})) AS v"
            verify(typedNull, [typedNull.replace("11,22", "33,44")], [])
        }
        // One microsecond or the number 1 selects the second item. The selector itself must stay fixed.
        String input = source == "TIME(6)" ? "00:00:00.000001" : "1"
        String index = "CAST(CAST('${input}' AS ${source}) AS BIGINT) % 2 + 1"
        String lookup = "SELECT element_at([11,22],${index}) AS v"
        verify(lookup, [lookup.replace("11,22", "33,44")],
                [lookup.replace("'${input}'", source == "TIME(6)" ? "'00:00:00.000002'" : "'2'")])
        // Non-strict overflow produces NULL, independently of the caller's time zone.
        String large = source == "TIME(6)" ? "01:00:00" : "100000"
        String overflow = "SELECT element_at([11,22],CAST(CAST('${large}' AS ${source}) AS TINYINT)) AS v"
        verify(overflow, [overflow.replace("11,22", "33,44")], [])
    }
    // Comparing with direct execution in the caller's zone detects a frozen creator-side hour or day.
    String savedZone = sql("SELECT @@time_zone")[0][0]
    try {
        sql "SET time_zone='+00:00'"
        String east = "SELECT /*+ SET_VAR(time_zone='+01:00') */ "
        String concat = "CAST(CAST(CONCAT('2024-01-01',' 00:00:00+00:00') AS TIMESTAMPTZ) AS DATETIME)"
        for (String query : ["SELECT ${concat} AS v", "SELECT * FROM (VALUES (${concat})) d",
                "SELECT * REPLACE(${concat} AS v) FROM spm_v1_provenance ORDER BY k"]) {
            String changed = query.replace("00:00:00", "00:00:01")
            String plan = verify(query, [changed, changed.replace("SELECT ", east)], [])
            assertTrue(plan.contains("concat(_spm_const_var("), plan)
        }
        for (String op : ["CAST", "TRY_CAST"]) {
            for (String target : ["DATETIME", "TIMESTAMP_NS", "TIMESTAMPTZ"]) {
                String stamp = "${op}('2024-01-01 23:00:00+00:00' AS ${target})"
                String lookup = "SELECT element_at([11,22],DAY(${stamp})) AS v"
                String changed = lookup.replace("SELECT ", east)
                String plan = verify(lookup, [changed, changed.replace("11,22", "33,44")],
                        [lookup.replace("23:00:00", "22:00:00")])
                assertTrue(plan.contains("${op}('2024-01-01 23:00:00+00:00' AS "), plan)
            }
        }
        // The selector is fixed. Its inputs may fold, but its local date/hour must follow the caller.
        String fixedText = "SELECT element_at([11,22],length(concat('a','b'))) AS v"
        String foldedText = verify(fixedText, [fixedText.replace("11,22", "33,44")],
                [fixedText.replace("'b'", "'bb'")])
        assertFalse(foldedText.contains("concat("), foldedText)
        String uuid = "to_uuid_or_zero('00000000-0000-7000-8000-000000000000')"
        for (String selector : ["DAY(CAST(CONCAT('2024-01-01',' 23:00:00') AS DATETIME))",
                "DAY(TRY_CAST(CONCAT('2024-01-01',' 23:00:00.123456789') AS TIMESTAMP_NS))",
                "DAY(CAST(CONCAT('2024-01-01',' 23:00:00+00:00') AS DATETIME))",
                "HOUR(uuid_v7_to_datetime(${uuid}))+1"]) {
            String lookup = "SELECT element_at([11,22],${selector}) AS v"
            String shifted = lookup.replace("SELECT ", east)
            verify(lookup, [shifted, shifted.replace("11,22", "33,44")], [])
        }
        for (String expr : ["HOUR(FROM_UNIXTIME(4 DIV 2))+1", "HOUR(FROM_SECOND(5%2))+1",
                "HOUR(FROM_SECOND(ABS(1)))+1", "HOUR(${concat})+1",
                "CAST(CAST('2024-01-01 00:00:01+00:00' AS DATETIME) AS BIGINT) % 1000000"]) {
            String lookup = "SELECT element_at([11,22],${expr}) AS v"
            verify(lookup, [lookup.replace("SELECT ", east)], [])
        }
        for (String type : ["JSON", "VARIANT", "TIME(6)"]) {
            String lookup = "SELECT element_at([11,22],CAST(CAST(1 AS ${type}) AS BIGINT)%2+1) AS v"
            verify(lookup, [lookup.replace("11,22", "33,44")], [lookup.replace("CAST(1 AS", "CAST(2 AS")])
        }
    } finally {
        sql "SET time_zone='${savedZone}'"
    }
    String overflowPlan = verify("SELECT CAST(EXP(PI()+PI()) AS TINYINT) AS v", [], [])
    assertTrue(overflowPlan.contains("CAST(NULL AS TINYINT)"), overflowPlan)
    // A stable output type (SIGN, COUNT or an outer CAST) can hide a loss of
    // precision inside the expression. Require a hit and compare actual values.
    sql "SET enable_decimal256=false"
    sql "SET decimal_overflow_scale=6"
    String piValue = "CAST(PI() AS DECIMAL(16,15))"
    String largeValue = "9223372036854775808"
    String wideValue = "100000000000000000000000000000.0"
    String ordered = " FROM spm_v1_provenance ORDER BY k"
    // Equivalent conditional branches must agree before an outer CAST can hide a change in scale.
    def product = { String expr -> "CAST(($expr) * CAST(1.234567891 AS DECIMAL(36,9)) AS DECIMAL(20,11))" }
    ["NULL", "1", "CAST(NULL AS TINYINT)"].each { other ->
        String branch = "CASE WHEN k=1 THEN 0.25 ELSE $other END"
        String choiceExpr = "IF(k=1,0.25,$other)"
        def (expected, caseMeta) = JdbcUtils.executeToList(context.getConnection(),
                "SELECT $branch AS n, ${product(branch)} AS v" + ordered)
        def (actual, ifMeta) = JdbcUtils.executeToList(context.getConnection(),
                "SELECT $choiceExpr AS n, ${product(choiceExpr)} AS v" + ordered)
        assertEquals(expected, actual)
        assertEquals(caseMeta.getPrecision(1), ifMeta.getPrecision(1))
        assertEquals(caseMeta.getScale(1), ifMeta.getScale(1))
    }
    ["": "NULL", " ELSE NULL": "_spm_const_var(3)",
     " ELSE CAST(NULL AS TINYINT)": "CAST(_spm_const_var(3) AS TINYINT)"].each { suffix, otherwise ->
        String branch = "CASE WHEN k=1 THEN 1${suffix} END"
        String query = "SELECT ${product(branch)} AS v" + ordered
        String frozen = verify(query, [query.replace("THEN 1", "THEN 0.25")], [])
        assertTrue(frozen.contains("if(") && frozen.contains("_spm_const_var(2), ${otherwise})"), frozen)
    }
    sql "SET disable_nereids_expression_rules='CASE_WHEN_TO_IF'"
    try {
        String query = "SELECT CASE WHEN k=1 THEN 1 END AS v" + ordered
        String frozen = verify(query, [query.replace("THEN 1", "THEN 0.25")], [])
        assertTrue(frozen.contains("CASE WHEN"), frozen)
    } finally {
        sql "SET disable_nereids_expression_rules=''"
    }
    String ifQuery = "SELECT ${product('IF(k=1,0.25,1)')} AS v" + ordered
    verify(ifQuery, [ifQuery.replace(",1)", ",100)")], [ifQuery.replace(",1)", ",1000)")])

    String difference = "SELECT SIGN(${piValue} - ${largeValue}) AS v"
    verify(difference, [difference.replace(largeValue, "3")], [])
    String decimalDifference = difference.replace(largeValue, wideValue)
    verify(decimalDifference, [decimalDifference.replace(wideValue, "3.14159265")],
            [decimalDifference.replace(wideValue, "3.141592654")])
    String distinctRows = "SELECT COUNT(DISTINCT x) AS v FROM " +
            "(SELECT ${piValue} AS x UNION ALL SELECT ${wideValue} AS x) u"
    verify(distinctRows, [distinctRows.replace(wideValue, "3.14159265")], [])
    String branches = "SELECT CAST(CASE WHEN k IS NULL THEN ${wideValue} ELSE ${piValue} END AS DECIMAL(38,15)) AS v"
    verify(branches + ordered, [branches.replace(wideValue, "3.14159265") + ordered], [])
    String choice = "IF(k IS NULL, ${largeValue}, ${piValue})"
    [choice, "CAST(${choice} AS DECIMAL(38,15))"].each { value ->
        String query = "SELECT ${value} AS v" + ordered
        verify(query, [query.replace(largeValue, "9223372036854775809"),
                query.replace(largeValue, "10000000000000000000")],
                [query.replace(largeValue, "100000000000000000000000000000000")])
    }

    // Both branches are LARGEINT at capture. Folding a nonliteral to a bare integer
    // changes the minimum precision used when a caller supplies a decimal.
    String computed = "CAST(EXP(EXP(PI()) + EXP(PI())) AS LARGEINT)"
    ["LEAST(${computed}, ${largeValue})", "IF(k IS NULL, ${computed}, ${largeValue})",
     "IFNULL(${largeValue}, ${computed})", "COALESCE(${largeValue}, ${computed})"].each { fn ->
        String query = "SELECT CAST(${fn} AS DECIMAL(38,15)) AS v" + ordered
        verify(query, [query.replace(largeValue, "3.141592653589793")], [])
    }
    ["k - '1'", "'1' - k", "COALESCE('1', k)", "GREATEST('1', k)"].each { expr ->
        String query = "SELECT ${expr} AS v" + ordered
        verify(query, [query.replace("'1'", "'2'")],
                [query.replace("'1'", "'1.5'"), query.replace("'1'", "2")])
    }
    String subtractDecimal = "SELECT CAST(k AS DECIMAL(12,4)) - '1' AS v" + ordered
    verify(subtractDecimal, [subtractDecimal.replace("'1'", "'2.5'")],
            [subtractDecimal.replace("'1'", "'1.12345'")])
    String numeric = "SELECT k FROM spm_v1_provenance WHERE k>100000 ORDER BY k"
    verify(numeric, [numeric.replace("100000", "1.5"), numeric.replace("100000", "1e40")],
            [numeric.replace("100000", "'1'")])

    // Check each changed argument against the unmodified SQL path, including column metadata.
    def checkArgs = { String expr, String from, String to, String suffix = " ORDER BY k" ->
        String bind = "SELECT ${expr} AS v FROM spm_v1_provenance" + suffix
        String caller = bind.replace(from, to)
        assertTrue(caller != bind, bind)
        verify(bind, [caller], [])
    }

    // Dictionary identifiers and result columns must be literal during signature selection.
    String db = sql("SELECT DATABASE()")[0][0].toString()
    sql "DROP DICTIONARY IF EXISTS spm_lookup"
    sql "DROP TABLE IF EXISTS spm_lookup_src"
    sql """CREATE TABLE spm_lookup_src(id INT NOT NULL, x INT NOT NULL, y VARCHAR(20) NOT NULL)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_lookup_src VALUES (1,10,'a'),(2,20,'b')"
    sql """CREATE DICTIONARY spm_lookup USING spm_lookup_src (id KEY,x VALUE,y VALUE)
        LAYOUT(HASH_MAP) PROPERTIES('data_lifetime'='600')"""
    try {
        waitDictionaryReady("spm_lookup")
        String one = "SELECT dict_get('${db}.spm_lookup','x',k) AS v FROM spm_v1_provenance WHERE k=1"
        verify(one, [one.replace("k=1", "k=2")], [one.replace("'x'", "'y'")])
        String constantKey = one.replace(",k)", ",1)")
        verify(constantKey, [constantKey.replace(",1)", ",2)")], [])
        String many = "SELECT dict_get_many('${db}.spm_lookup',['x','y'],struct(k)) AS v " +
                "FROM spm_v1_provenance WHERE k=1"
        verify(many, [many.replace("k=1", "k=2")], [many.replace("'x','y'", "'y','x'")])
        String structKey = many.replace("struct(k)", "struct(1)")
        verify(structKey, [structKey.replace("struct(1)", "struct(2)")], [])
    } finally {
        sql "DROP DICTIONARY IF EXISTS spm_lookup"
    }

    checkArgs("width_bucket(k,0,10,4)", "0,10", "0.5,10.5")
    checkArgs("width_bucket(k,0.5,10,4)", "0.5", "1.5")
    checkArgs("width_bucket(k,k-1,10,4)", "k-1", "k-2")
    checkArgs("width_bucket(k,CAST(0 AS INT),10,4)", ",4)", ",5)")
    checkArgs("width_bucket(k,0,10,2+2)", "2+2", "3+2")
    String bucket = "SELECT width_bucket(k,0,10,4) AS v FROM spm_v1_provenance ORDER BY k"
    verify(bucket, [], [bucket.replace(",4)", ",2+2)"), bucket.replace(",0,", ",0.1,")])
    test {
        sql '''CREATE SESSION BASELINE PLAN "SELECT width_bucket(k,0,10,k) FROM spm_v1_provenance"'''
        exception "The fourth argument of WidthBucket must be a constant"
    }

    checkArgs("field(k,1,2)", "1,2", "2,3")
    checkArgs("ngram_search(s,'abc',2)", "2)", "3)")
    checkArgs("sha2(s,256)", "256", "512")
    checkArgs("split_by_regexp(s,'b',2)", "2)", "3)")
    checkArgs("array_apply([1,2],'>',1)", ",1)", ",2)")
    checkArgs("regexp_replace(s,'a','x','i')", "'i'", "'c'")
    checkArgs("regexp_replace_one(s,'a','x','i')", "'i'", "'c'")
    checkArgs("array_sort(array_shuffle([1,2],10))", "10", "20")
    String trunc = "SELECT date_trunc('year',CAST('2024-01-01' AS DATE)) AS v FROM spm_v1_provenance ORDER BY k"
    verify(trunc, [trunc.replace("2024", "2025"), trunc.replace("year", "month")], [])
    checkArgs("date_trunc(DATE '2024-01-17','day')", "'day'", "'month'")
    checkArgs("nth_value(k,1) OVER(ORDER BY k)", ",1)", ",2)")
    // Fix the scale expression, including inside a predicate whose output type is always BOOLEAN.
    ["round", "truncate", "ceil", "ceiling", "floor", "dround", "dceil", "dfloor", "round_bankers"].each { fn ->
        String bind = "SELECT ${fn}(CAST(k+0.2345 AS DECIMAL(12,4)),2) AS v FROM spm_v1_provenance ORDER BY k"
        verify(bind, [bind.replace("0.2345", "0.3456")], [bind.replace(",2)", ",3)")])
    }
    String rounded = "SELECT round(CAST(k+0.2345 AS DECIMAL(12,4)),2)=1.235 AS v FROM spm_v1_provenance ORDER BY k"
    verify(rounded, [rounded.replace("0.2345", "0.3456")], [rounded.replace(",2)", ",3)")])

    checkArgs("ntile(2) OVER(ORDER BY k)", "2)", "3)")
    checkArgs("ntile(1+1) OVER(ORDER BY k)", "1+1", "1+2")
    checkArgs("lag(k,1,0) OVER(ORDER BY k)", ",1,0)", ",2,9)")
    checkArgs("lead(k,1) OVER(ORDER BY k)", ",1)", ",2)")
    checkArgs("first_value(nullif(k,1),false) OVER(ORDER BY k)", "false", "true")
    // The first row is NULL. IGNORE NULLS needs the following row even on the first output row.
    checkArgs("first_value(nullif(k,1),false) OVER(ORDER BY k ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING)",
            "false", "true")
    checkArgs("last_value(nullif(k,2),true) OVER(ORDER BY k)", "true", "false")

    checkArgs("percentile(k,0.5)", "0.5", "0.75", "")
    checkArgs("percentile_approx(k,0.5)", "0.5", "0.75", "")
    checkArgs("percentile_reservoir(k,0.5)", "0.5", "0.75", "")
    checkArgs("percentile_array(k,[0.5,0.75])", "0.5,", "0.25,", "")
    checkArgs("percentile_approx_array(k,[0.5,0.75])", "0.5,", "0.25,", "")
    checkArgs("percentile_approx_weighted(k,k,0.5)", "0.5", "0.75", "")
    checkArgs("array_sort(collect_list(k,3))", ",3)", ",4)", "")
    checkArgs("array_sort(collect_set(k,3))", ",3)", ",4)", "")
    checkArgs("histogram(k,2)", "2)", "3)", "")
    checkArgs("topn(k,2)", "2)", "3)", " WHERE k=1")
    checkArgs("topn_array(k,2)", "2)", "3)", " WHERE k=1")
    checkArgs("topn_weighted(k,k,2)", "2)", "3)", "")
    checkArgs("exponential_moving_average(2,k,k)", "2,k", "3,k", "")
    checkArgs("group_concat(s,',' ORDER BY k)", "','", "';'", "")
    checkArgs("window_funnel(60,'default',CAST('2025-01-01' AS DATETIME),k=1,k=2)", "60,", "30,", "")
    checkArgs("sequence_match('(?1)(?2)',CAST('2025-01-01' AS DATETIME),k=1,k=2)", "(?1)(?2)", "(?2)(?1)", "")

    // The caller's argument must pass the ordinary function checks even after a valid capture.
    String percentile = "SELECT percentile_reservoir(k,0.5) AS v FROM spm_v1_provenance"
    def percentileId = sql('CREATE SESSION BASELINE PLAN "' + percentile + '"')[0][0]
    try {
        assertTrue(sql("EXPLAIN ${percentile}").toString().contains("SPM baseline hit: id=${percentileId},"))
        test {
            sql percentile.replace("0.5", "1.25")
            exception "percentile_reservoir level must be in [0, 1]"
        }
    } finally {
        sql "DROP BASELINE PLAN ${percentileId}"
    }

    ["element_at", "struct_element"].each { name ->
        String field = "SELECT ${name}(struct(k,s),1) AS v FROM spm_v1_provenance WHERE k>0 ORDER BY k"
        verify(field, [field.replace("k>0", "k>1")], [field.replace(",1)", ",2)")])
    }
    String stack = "SELECT k,x,y FROM spm_v1_provenance LATERAL VIEW stack(2,1,2,3) a AS x,y WHERE k>0 ORDER BY k,x"
    verify(stack, [stack.replace("k>0", "k>1"), stack.replace("2,1,2,3", "2,1,2,4")],
            [stack.replace("2,1,2,3", "3,1,2,3,4")])
    verify("SELECT array_join([1,NULL],',') AS v", ["SELECT array_join([NULL,2],',') AS v"], [])
    String replaceArray = "SELECT * REPLACE(array(1.2,NULL) AS v) FROM spm_v1_provenance ORDER BY k"
    verify(replaceArray, [replaceArray.replace("NULL", "10")], [replaceArray.replace("1.2", "NULL")])
    checkArgs("array(k,NULL)", "NULL", "2")
    String orderedArray = "SELECT array(k,NULL) AS v FROM spm_v1_provenance ORDER BY v LIMIT 1"
    verify(orderedArray, [], [orderedArray.replace("NULL", "2")])
    checkArgs("array(k,1)", ",1)", ",NULL)")
    checkArgs("array(NULL,2+1)", "NULL", "1")
    verify("SELECT array_sum(array(1,NULL)) AS v", ["SELECT array_sum(array(1,200)) AS v"],
            ["SELECT array_sum(array(NULL,NULL)) AS v"])
    String union = "SELECT CAST(x AS STRING) AS v FROM (SELECT array(PI()) AS x UNION ALL " +
            "SELECT array('1',NULL) AS x) u ORDER BY v"
    verify(union, [], [union.replace("'1'", "NULL"), union.replace("'1'", "1")])

    String like = "SELECT k FROM spm_v1_provenance WHERE s LIKE 'a%' ESCAPE '#' ORDER BY k"
    verify(like, [like.replace("'#'", "'a'"), like.replace("a%", "b%")],
            [like.replace(" ESCAPE '#'", "")])
    verify(like, [like.replace("'#'", "'a'")], [],
            like.replace("SELECT ", "SELECT /*+ ORDERED */ "))

    // Bracket literals use one marker. ARRAY constructors keep their argument positions.
    ["[1,2]", "array(1,2)"].each { expr ->
        String bind = "SELECT ${expr} AS v"
        verify(bind, ["1,200", "1,2.5", "1,NULL", "NULL,2"].collect { bind.replace("1,2", it) },
                ["1", "'1','2'", "NULL,NULL"].collect { bind.replace("1,2", it) } + ["SELECT 2 AS v"])
        String mixed = bind.replace("1,2", "1,NULL")
        verify(mixed, ["200,NULL", "NULL,1", "1,2"].collect { mixed.replace("1,NULL", it) },
                ["NULL,'2'", "NULL,NULL"].collect { mixed.replace("1,NULL", it) })
    }
    // Pinning the untyped NULL to DECIMAL(2,1) changes the caller's text from [3, null] to [3.0, null].
    verify("SELECT CAST(array(1.2,NULL) AS STRING) AS v",
            ["SELECT CAST(array(3,NULL) AS STRING) AS v", "SELECT CAST(array(3,4) AS STRING) AS v",
             "SELECT CAST(array(NULL,3) AS STRING) AS v", "SELECT CAST(array(3,12) AS STRING) AS v"], [])
    verify("SELECT array_map(x -> x+1,[1,2]) AS v", ["SELECT array_map(x -> x+2,[2,3]) AS v"],
            ["SELECT array_map(x -> x+1,[1,2,3]) AS v"])
    verify("SELECT array_concat([1,2],[3,200]) AS v", ["SELECT array_concat([3,4],[3,200]) AS v"],
            ["SELECT array_concat([3,40000],[3,200]) AS v"])
    // A fixed DECIMAL array is still widened at binding. Keep its original precision for replay.
    String fixedSum = "SELECT element_at([11,22],cast(array_sum([1.2]) as int)) AS v"
    String sumPlan = verify(fixedSum, [fixedSum.replace("SELECT ", "SELECT /*+ SET_VAR(enable_decimal256=true) */ ")],
            [fixedSum.replace("1.2", "2.3")])
    assertTrue(sumPlan.contains("array_sum(") && !sumPlan.contains("DECIMALV3(38,"), sumPlan)
    verify("SELECT array_sum([1.2]) AS v", ["SELECT array_sum([2.3]) AS v"],
            ["SELECT array_sum([1.23]) AS v"])
    verify("SELECT array_sum(array(1.2)) AS v", ["SELECT array_sum(array(2.3)) AS v"], [])
    verify("SELECT array(array(k,1)) AS v FROM spm_v1_provenance ORDER BY k",
            ["SELECT array(array(k,2)) AS v FROM spm_v1_provenance ORDER BY k"], [])
    verify("SELECT array(array(1,2)) AS v", [], ["SELECT array(array(3,4)) AS v"])
    verify("SELECT 1 AS v", [], ["SELECT [1,2] AS v"])

    // The same frozen predicate retains all rows in English and none in French.
    String localeFilter = "SELECT /*+ SET_VAR(lc_time_names='en_US') */ k FROM spm_v1_provenance " +
            "WHERE dayname(DATE '2024-01-01')='Monday' ORDER BY k"
    String frenchFilter = localeFilter.replace("en_US", "fr_FR")
    verify(localeFilter, [frenchFilter, frenchFilter.replace("SET_VAR(", "SET_VAR(time_zone='+00:00',"),
            frenchFilter.replace("SET_VAR(", "SET_VAR(query_timeout=100,")], [])

    // A zoned group key shares a marker with x at UTC and y at +08. The two captures
    // have the same number and types of markers, but their frozen texts cannot be interchanged.
    String mirrored = "SELECT k, days_add(TIMESTAMP '2024-01-01 00:00:00',k) AS x, " +
            "days_add(TIMESTAMP '2024-01-01 08:00:00',k) AS y FROM spm_v1_provenance " +
            "GROUP BY k, days_add(TIMESTAMP '2024-01-01 00:00:00+00:00',k) ORDER BY k"
    String originalZone = sql("SELECT @@time_zone")[0][0].toString()
    try {
        // PARSE reads the offset literal in the initial session zone. FROM_UNIXTIME
        // uses the caller's effective zone when the substituted argument is folded.
        sql "SET time_zone='+00:00'"
        String withSeconds = "SELECT FROM_UNIXTIME(CAST(PI() AS INT)) AS v"
        String secondsPlan = verify(withSeconds,
                [withSeconds.replace("SELECT ", "SELECT /*+ SET_VAR(time_zone='+08:00') */ ")], [])
        assertTrue(secondsPlan.contains("from_unixtime(CAST(3 AS INT))"), secondsPlan)
        String plainZone = "SELECT TIMESTAMP '2024-01-01 00:00:00+00:00' AS v, " +
                "from_unixtime(0) AS f FROM spm_v1_provenance WHERE k=1"
        String east = plainZone.replace("SELECT ", "SELECT /*+ SET_VAR(time_zone='+08:00') */ ")
        String west = east.replace("time_zone='+08:00'", "time_zone='-08:00'")
        verify(plainZone, [east, west], [])
        verify(east, [plainZone, west, west.replace("unixtime(0)", "unixtime(3600)")], [])
        assertEquals("+00:00", sql("SELECT @@time_zone")[0][0])

        String zoneFilter = "SELECT /*+ SET_VAR(time_zone='+00:00') */ k FROM spm_v1_provenance " +
                "WHERE from_unixtime(0)='1970-01-01 08:00:00' ORDER BY k"
        verify(zoneFilter, [zoneFilter.replace("+00:00", "+08:00")], [])

        String nested = "SELECT (SELECT /*+ SET_VAR(time_zone='+08:00') */ from_unixtime(0)) AS dt " +
                "FROM spm_v1_provenance WHERE k=1"
        verify(nested, [nested.replace("+08:00", "+01:00"),
                        nested.replace("/*+ SET_VAR(time_zone='+08:00') */ ", "")],
                [nested.replace("SELECT (", "SELECT /*+ SET_VAR(time_zone='+00:00') */ (")])

        def roles = ["+00:00", "+08:00"].collect { zone ->
            sql "SET time_zone='${zone}'"
            def id = sql('CREATE SESSION BASELINE PLAN "' + mirrored + '"')[0][0]
            try {
                String stored = sql("SHOW BASELINE PLANS WHERE id=${id}")[0][4].toString()
                def role = (stored =~ /roles:([0-9a-f]+)/)
                assertTrue(role.find(), stored)
                assertTrue(sql("EXPLAIN ${mirrored}").toString().contains("SPM baseline hit: id=${id},"))
                checkRowsAndTypes(mirrored)
                String other = zone == "+00:00" ? "+08:00" : "+00:00"
                String hinted = mirrored.replace("SELECT ", "SELECT /*+ SET_VAR(time_zone='${other}') */ ")
                assertTrue(sql("EXPLAIN ${hinted}").toString().contains("SPM baseline hit: id=${id},"))
                checkRowsAndTypes(hinted)
                assertEquals(zone, sql("SELECT @@time_zone")[0][0])
                sql "SET time_zone='${other}'"
                assertFalse(sql("EXPLAIN ${hinted}").toString().contains("SPM baseline hit: id=${id},"))
                checkRowsAndTypes(hinted)
                return role.group(1)
            } finally {
                sql "DROP BASELINE PLAN ${id}"
            }
        }
        assertNotEquals(roles[0], roles[1])
    } finally {
        sql "SET time_zone='${originalZone}'"
    }

    // Field values can change independently. Names, selectors and explicit cast targets stay fixed.
    verify("SELECT struct(CAST(2 AS INT)).col1 AS c",
            ["SELECT struct(CAST(3 AS INT)).col1 AS c", "SELECT struct(CAST(NULL AS INT)).col1 AS c"],
            ["SELECT struct(CAST(2 AS BOOLEAN)).col1 AS c", "SELECT struct(CAST('3' AS INT)).col1 AS c"])
    verify("SELECT struct(2).col1 AS c",
            ["SELECT struct(3).col1 AS c", "SELECT struct(100000).col1 AS c", "SELECT struct(1.25).col1 AS c"],
            ["SELECT struct('3').col1 AS c", "SELECT struct(NULL).col1 AS c"])
    // A derived header must follow the caller even when the one-row query has no FROM or AS.
    verify("SELECT struct(2).col1", ["SELECT struct(1.25).col1"], [])
    verify("SELECT struct(1,1).col2 AS c", ["SELECT struct(3,4).col2 AS c"],
            ["SELECT struct(1,1).col1 AS c", "SELECT struct(1,1,1).col2 AS c"])
    verify("SELECT named_struct('a',1,'b',2).b AS c", ["SELECT named_struct('a',3,'b',4).b AS c"],
            ["SELECT named_struct('a',1,'b',2).a AS c", "SELECT named_struct('x',1,'b',2).b AS c",
             "SELECT named_struct('b',1,'a',2).b AS c"])
    verify("SELECT named_struct('a',named_struct('b',2)).a.b AS c",
            ["SELECT named_struct('a',named_struct('b',3)).a.b AS c"], [])
    verify("SELECT element_at(struct(1,2),2) AS c", ["SELECT element_at(struct(3,4),2) AS c"],
            ["SELECT element_at(struct(1,2),1) AS c"])
    verify("SELECT element_at(struct(2),'col1') AS c", ["SELECT element_at(struct(3),'col1') AS c"], [])
    String structQuery = "SELECT struct(k+1).col1 AS c FROM spm_v1_provenance ORDER BY k"
    verify(structQuery, [structQuery.replace("k+1", "k+2")], [])
    verify(structQuery, [structQuery.replace("k+1", "k+2")], [],
            structQuery.replace("SELECT ", "SELECT /*+ ORDERED */ "))
    test {
        sql """CREATE SESSION BASELINE PLAN "SELECT struct(1,2).col1 AS c FROM spm_v1_provenance"
               WITH "SELECT struct(1,2).col2 AS c FROM spm_v1_provenance" """
        exception "output column 1 reads"
    }
    verify("SELECT struct(NULL,1).col2 AS c", ["SELECT struct(NULL,2).col2 AS c"],
            ["SELECT struct(TRUE,1).col2 AS c"])
    verify("SELECT map('a',2).a AS c", [], ["SELECT map('a',3).a AS c"])
    qt_struct_field "SELECT struct(CAST(2 AS INT)).col1 AS c"

    // Preserve NULL_TYPE in a fixed container constructor; allow independent parameters to vary.
    String arrayQuery = "SELECT k,k>0 OR element_at(array(NULL),1) AS c FROM spm_v1_provenance ORDER BY k"
    verify(arrayQuery, [arrayQuery.replace("k>0", "k>1")],
            [arrayQuery.replace("array(NULL)", "array(TRUE)")])
    qt_null_array arrayQuery

    String mapQuery = "SELECT k,k>0 OR element_at(map_keys({NULL:1}),1) AS c FROM spm_v1_provenance ORDER BY k"
    verify(mapQuery, [mapQuery.replace("k>0", "k>1")], [])
    qt_null_map mapQuery

    // Check the offset as a literal while retaining its marker for replay.
    String nthQuery = "SELECT k,k<0 OR nth_value(NULL,1) OVER(ORDER BY k) AS c FROM spm_v1_provenance ORDER BY k"
    verify(nthQuery, [nthQuery.replace("k<0", "k<2"), nthQuery.replace("NULL,1", "NULL,2")], [])
    qt_nth nthQuery

    // A scalar subquery in a REPLACE expression uses the ordinary subquery traversal.
    String starQuery = "SELECT * REPLACE((SELECT max(v) FROM spm_v1_provenance WHERE k>0) AS v) " +
            "FROM spm_v1_provenance ORDER BY k"
    verify(starQuery, [starQuery.replace("k>0", "k>1")], [])
    qt_replace_subquery starQuery
    String castQuery = "SELECT * REPLACE(CAST(k AS BIGINT) AS k) FROM spm_v1_provenance WHERE k>0 ORDER BY v"
    verify(castQuery, [castQuery.replace("k>0", "k>1")], [])
    qt_replace_cast castQuery

    String existsQuery = "SELECT k FROM spm_v1_provenance t WHERE EXISTS " +
            "(SELECT 1 FROM spm_v1_provenance d WHERE d.k=t.k AND d.v>10) ORDER BY k"
    String changedProjection = existsQuery.replace("SELECT 1 FROM", "SELECT 2 FROM")
    verify(existsQuery, [existsQuery.replace("d.v>10", "d.v>20"), changedProjection,
            changedProjection.replace("d.v>10", "d.v>20"),
            existsQuery.replace("SELECT 1 FROM", "SELECT NULL FROM")],
            [existsQuery.replace("SELECT 1 FROM", "SELECT d.v FROM"),
             changedProjection.replace("d.v>10", "d.v<10")])
    String antiQuery = existsQuery.replace("WHERE EXISTS", "WHERE NOT EXISTS")
    verify(antiQuery, [antiQuery.replace("SELECT 1 FROM", "SELECT 'x' FROM").replace("d.v>10", "d.v>20")],
            [existsQuery])
    String tupleQuery = existsQuery.replace("SELECT 1 FROM", "SELECT 1 AS a,2 AS b FROM")
    verify(tupleQuery, [tupleQuery.replace("1 AS a,2 AS b", "NULL AS a,5.25 AS b")],
            [tupleQuery.replace("1 AS a", "1 AS x")])
    String distinctQuery = existsQuery.replace("SELECT 1 FROM", "SELECT DISTINCT 1 FROM")
    verify(distinctQuery, [distinctQuery.replace("DISTINCT 1", "DISTINCT 2"),
            distinctQuery.replace("DISTINCT 1", "DISTINCT NULL").replace("d.v>10", "d.v>20")],
            [changedProjection, distinctQuery.replace("DISTINCT 1", "DISTINCT d.v")])
    // An uncorrelated existence filter must preserve left multiplicity for a right
    // input containing multiple rows, a single row, or no rows.
    for (String op : ["EXISTS", "NOT EXISTS"]) {
        String plain = "SELECT k FROM spm_v1_provenance WHERE ${op} " +
                "(SELECT 1 FROM spm_v1_provenance d WHERE d.v>10) ORDER BY k"
        String changed = plain.replace("SELECT 1 FROM", "SELECT 2 FROM")
        verify(plain, [changed, changed.replace("d.v>10", "d.v>20"),
                changed.replace("d.v>10", "d.v>30")], [])
        String distinct = plain.replace("SELECT 1 FROM", "SELECT DISTINCT 1 FROM")
        String changedDistinct = distinct.replace("DISTINCT 1", "DISTINCT 'x'")
        verify(distinct, [changedDistinct, changedDistinct.replace("d.v>10", "d.v>30")], [])
    }
    String noFrom = "SELECT k FROM spm_v1_provenance WHERE k>0 AND EXISTS (SELECT 1) ORDER BY k"
    verify(noFrom, [noFrom.replace("SELECT 1", "SELECT NULL").replace("k>0", "k>1")], [])
    String hinted = existsQuery.replace("SELECT 1 FROM", "SELECT /*+ SET_VAR(query_timeout=60) */ 1 FROM")
    verify(hinted, [hinted.replace("1 FROM", "2 FROM").replace("d.v>10", "d.v>20")], [])
    qt_exists existsQuery

    String oneRow = "SELECT COALESCE(d.n,ARRAY(7)) AS a,d.n OR FALSE AS b FROM (SELECT NULL AS n) d"
    verify(oneRow, [oneRow.replace("ARRAY(7)", "ARRAY(8)")], [oneRow.replace("ARRAY(7)", "ARRAY(7,8)")])
    qt_one_row oneRow
}
