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

suite("test_spm_frozen_type_correctness", "spm") {
    sql "SET enable_sql_cache=false"
    sql "SET enable_spm_fallback=false"
    sql "DROP TABLE IF EXISTS spm_frozen_type_t"
    sql """CREATE TABLE spm_frozen_type_t (k INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_frozen_type_t VALUES (1), (3)"
    sql "DROP TABLE IF EXISTS spm_frozen_type_nonnull_t"
    sql """CREATE TABLE spm_frozen_type_nonnull_t (k BIGINT NOT NULL)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_frozen_type_nonnull_t VALUES (9007199254740993)"

    sql "DROP TABLE IF EXISTS spm_frozen_comparison_outer"
    sql """CREATE TABLE spm_frozen_comparison_outer (g INT, s VARCHAR(20) NOT NULL)
        DUPLICATE KEY(g) DISTRIBUTED BY HASH(g) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_frozen_comparison_outer VALUES (1,'bad'), (2,'2'), (3,'bad'), (4,'4')"
    sql "DROP TABLE IF EXISTS spm_frozen_comparison_inner"
    sql """CREATE TABLE spm_frozen_comparison_inner (g INT, k INT NOT NULL)
        DUPLICATE KEY(g) DISTRIBUTED BY HASH(g) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_frozen_comparison_inner VALUES (1,1), (2,1), (4,4)"

    // The creation value cannot be represented by the recorded comparison target.
    Set<String> rejectedCaptures = [
        "unified_int_decimal_wide_false", "unified_int_decimal_wide_true"
    ] as Set
    // These queries freeze and replay the original bind SQL, but their caller
    // variants cannot satisfy V1's independent source-role and target-type checks.
    Set<String> variantMisses = [
        // DECIMAL(4,2) cannot represent 100.0; integer targets cannot represent 3.25.
        "case_2_11", "case_2_14", "case_2_13_fixed", "fixed_column_cross_type",
        // Exact DOUBLE admission rejects decimal rounding or integers above 2^53.
        "case_3_3", "case_4_1", "case_4_2", "case_4_3", "case_4_4",
        "case_extra_coalesce_null", "case_extra_ifnull_null", "case_extra_if_false", "case_extra_if_type",
        "comparison_reverse_false", "comparison_reverse_true",
        "comparison_double_false", "comparison_double_true",
        "comparison_decimal_false", "comparison_decimal_true",
        "right_associated_intersect",
        // A changed character/numeric source domain cannot be admitted even if a
        // surrounding operator could coerce it to a common target.
        "case_5_1", "left_associated_union", "balanced_five_branch_union",
        "unified_string_double_false", "unified_string_double_true",
        "unified_string_int_false", "unified_string_int_true",
        "unified_date_typed_string_false", "unified_date_typed_string_true",
        "unified_boolean_int_string_false", "unified_boolean_int_string_true",
        "unified_correlated_dynamic_false", "unified_correlated_dynamic_true",
        "unified_nullsafe_dynamic_false", "unified_nullsafe_dynamic_true",
        // Array elements stay in their source domain. The IN list must admit every item exactly.
        "unified_array_string_double_false", "unified_array_string_double_true",
        "unified_in_length_double_false", "unified_in_length_double_true"
    ] as Set
    Set<String> verifiedTags = [] as Set

    def verify = { String tag, String bind, String caller ->
        sql "SET enable_spm_rewrite=false"
        def (nativeRows, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), caller)
        if (rejectedCaptures.contains(tag)) {
            test {
                sql 'CREATE GLOBAL BASELINE PLAN "' + bind + '"'
                exception "placeholder substitution failed"
            }
            assertTrue(verifiedTags.add(tag))
            sql "SET enable_spm_rewrite=true"
            assertFalse(sql("EXPLAIN ${bind}").toString().contains("SPM baseline hit:"))
            assertFalse(sql("EXPLAIN ${caller}").toString().contains("SPM baseline hit:"))
            quickTest(tag, caller, !caller.toLowerCase().contains("order by"))
            return
        }
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + bind.replace('"', '\\"') + '"')[0][0] as Long
        try {
            def stored = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'), plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0]
            String frozen = stored[1].toString()
            assertTrue(frozen.startsWith("/* SPM_FREEZE_V1 */"), tag)
            if (tag == "fixed_null_case") {
                assertTrue(frozen.contains("ELSE _spm_const_var(5)"), frozen)
            } else if (tag == "fixed_null_explicit") {
                assertTrue(frozen.contains("ELSE CAST(_spm_const_var(5) AS DECIMALV3(5, 2))"), frozen)
            } else if (tag == "case_3_3" || tag.startsWith("comparison_decimal_")
                    || tag.startsWith("comparison_reverse_")) {
                assertTrue(frozen.contains(" / ") && frozen.contains("AS INT)")
                        && frozen.contains("AS DECIMALV3(24, 10))"), frozen)
            } else if (tag.startsWith("comparison_double_")) {
                assertTrue(frozen.contains("CAST('2.0' AS DOUBLE)"), frozen)
            } else if (tag.startsWith("unified_array_int_double_")) {
                assertTrue(frozen.contains("_spm_const_var(1) = CAST(array(CAST(17 AS INT)) AS ARRAY<INT>)"), frozen)
            } else if (tag.startsWith("unified_array_decimal_double_")) {
                assertTrue(frozen.contains("_spm_const_var(1) = CAST(array(")
                        && frozen.contains("AS ARRAY<DECIMALV3(5, 2)>"), frozen)
            } else if (tag.startsWith("unified_predicate_operand_")) {
                assertTrue(frozen.contains("((k IS NULL) = _spm_const_var(1))"), frozen)
            } else if (tag == "case_5_1") {
                // A separately rendered right-hand UNION is needed to preserve its type alignment.
                assertTrue(frozen.contains("UNION ALL (SELECT x FROM (("), frozen)
            } else if (tag == "right_associated_intersect") {
                assertTrue(frozen.contains("INTERSECT (SELECT x FROM (("), frozen)
            } else if (tag == "case_extra_sum_pair") {
                assertTrue(frozen.contains("sum((x + ") && frozen.contains("sum((x - "), frozen)
            }
            sql "SET enable_spm_rewrite=true"
            assertTrue(sql("EXPLAIN ${bind}").toString().contains("SPM baseline hit: id=${id},"),
                    "${tag}: original bind")
            boolean expectedHit = !variantMisses.contains(tag)
            assertEquals(expectedHit, sql("EXPLAIN ${caller}").toString().contains("SPM baseline hit: id=${id},"),
                    "${tag}: caller")
            if (tag == "fixed_null_case") {
                String changed = caller.replace("ELSE NULL", "ELSE 0.25")
                assertFalse(sql("EXPLAIN ${changed}").toString().contains("SPM baseline hit: id=${id},"))
            }
            assertTrue(verifiedTags.add(tag), "Duplicate case: ${tag}")
            def (replayRows, replayMeta) = JdbcUtils.executeToList(context.getConnection(), caller)
            // Compare the row multiset except where the input specifies an order.
            def ordinary = nativeRows.collect { it.toString() }
            def rewritten = replayRows.collect { it.toString() }
            if (!caller.toLowerCase().contains("order by")) {
                ordinary.sort()
                rewritten.sort()
            }
            assertEquals(ordinary, rewritten, "${tag}: ${stored}")
            assertEquals(nativeMeta.getColumnCount(), replayMeta.getColumnCount(), tag)
            (1..nativeMeta.getColumnCount()).each { column ->
                assertEquals(nativeMeta.getColumnLabel(column), replayMeta.getColumnLabel(column), tag)
                assertEquals(nativeMeta.getColumnType(column), replayMeta.getColumnType(column), tag)
                assertEquals(nativeMeta.getColumnTypeName(column), replayMeta.getColumnTypeName(column), tag)
                assertEquals(nativeMeta.getPrecision(column), replayMeta.getPrecision(column), tag)
                assertEquals(nativeMeta.getScale(column), replayMeta.getScale(column), tag)
            }
            quickTest(tag, caller, !caller.toLowerCase().contains("order by"))
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }

    // Keep historical wrong-result examples, but check V1 frozen and matching boundaries separately.
    def cases = [
        ["case_2_1", '''''',
            '''SELECT 1 AS hit
 WHERE CAST(FLOOR(PI()) / FLOOR(E()) AS DECIMALV3(5,2)) = 1''',
            '''SELECT 1 AS hit
WHERE CAST(FLOOR(PI()) / FLOOR(E()) AS DECIMALV3(5,2)) = 1.5'''],
        ["case_2_2", '''''',
            '''SELECT k FROM spm_frozen_type_t
 WHERE 1 < CAST(PI() AS DECIMALV3(5,2)) ORDER BY k''',
            '''SELECT k FROM spm_frozen_type_t
WHERE 3.50 < CAST(PI() AS DECIMALV3(5,2))
ORDER BY k'''],
        ["case_2_3", '''''',
            '''SELECT a.k FROM spm_frozen_type_t a JOIN spm_frozen_type_t b
 ON a.k = b.k AND 1 < CAST(PI() AS DECIMALV3(5,2))
 ORDER BY a.k''',
            '''SELECT a.k FROM spm_frozen_type_t a JOIN spm_frozen_type_t b
ON a.k = b.k AND 3.50 < CAST(PI() AS DECIMALV3(5,2))
ORDER BY a.k'''],
        ["case_2_4", '''''',
            '''SELECT COUNT(*) AS n FROM spm_frozen_type_t
 HAVING 1 < CAST(PI() AS DECIMALV3(5,2))''',
            '''SELECT COUNT(*) AS n FROM spm_frozen_type_t
HAVING 3.50 < CAST(PI() AS DECIMALV3(5,2))'''],
        ["case_2_5", '''''',
            '''SELECT COUNT(*) AS n FROM spm_frozen_type_t
 GROUP BY IF(1 < CAST(PI() AS DECIMALV3(5,2)), k, MOD(k, 2))''',
            '''SELECT COUNT(*) AS n FROM spm_frozen_type_t
GROUP BY IF(3.50 < CAST(PI() AS DECIMALV3(5,2)), k, MOD(k, 2))'''],
        ["case_2_6", '''''',
            '''SELECT k FROM spm_frozen_type_t
 ORDER BY IF(1 < CAST(PI() AS DECIMALV3(5,2)), k, -k)''',
            '''SELECT k FROM spm_frozen_type_t
ORDER BY IF(3.50 < CAST(PI() AS DECIMALV3(5,2)), k, -k)'''],
        ["case_2_7", '''''',
            '''SELECT x FROM (SELECT 1 AS x) src
 WHERE x < CAST(PI() AS DECIMALV3(5,2))''',
            '''SELECT x FROM (SELECT 3.50 AS x) src
WHERE x < CAST(PI() AS DECIMALV3(5,2))'''],
        ["case_2_8", '''''',
            '''WITH src AS (SELECT 1 AS x)
 SELECT x FROM src WHERE x < CAST(PI() AS DECIMALV3(5,2))''',
            '''WITH src AS (SELECT 3.50 AS x)
SELECT x FROM src WHERE x < CAST(PI() AS DECIMALV3(5,2))'''],
        ["case_2_9", '''''',
            '''SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 2 AS x) u
 WHERE x < CAST(PI() AS DECIMALV3(5,2))''',
            '''SELECT x FROM (SELECT 3.50 AS x UNION ALL SELECT 2 AS x) u
WHERE x < CAST(PI() AS DECIMALV3(5,2))'''],
        ["case_2_10", '''''',
            '''SELECT k FROM spm_frozen_type_t
 WHERE 1.2 < CAST(PI() AS DECIMALV3(5,2)) ORDER BY k''',
            '''SELECT k FROM spm_frozen_type_t
WHERE 3.15 < CAST(PI() AS DECIMALV3(5,2))
ORDER BY k'''],
        ["case_2_11", '''''',
            '''SELECT k FROM spm_frozen_type_t
 WHERE 1.2 < CAST(EXP(PI()) AS DECIMALV3(4,2)) ORDER BY k''',
            '''SELECT k FROM spm_frozen_type_t
WHERE 100.0 < CAST(EXP(PI()) AS DECIMALV3(4,2))
ORDER BY k'''],
        ["case_2_14", '''''',
            '''SELECT r.k FROM
   (SELECT * REPLACE(1.2 AS k) FROM spm_frozen_type_t) r
 WHERE r.k < CAST(EXP(PI()) AS DECIMALV3(4,2))''',
            '''SELECT r.k FROM
  (SELECT * REPLACE(100.0 AS k) FROM spm_frozen_type_t) r
WHERE r.k < CAST(EXP(PI()) AS DECIMALV3(4,2))'''],
        ["case_3_1", '''''',
            '''SELECT 9223372036854775808 +
       (9223372036854775809 - 9223372036854775810) AS x''',
            '''SELECT 100000.0 + (1.0 - 2.0) AS x'''],
        ["case_3_2", '''SET enable_decimal256 = false;''',
            '''SELECT 9223372036854775808 +
       (9223372036854775809 - 9223372036854775810) AS x''',
            '''SELECT 9999999999999999999999999999999999999.9 + (0.1 - 0.1) AS x'''],
        ["case_3_3", '''''',
            '''SELECT 1 / CAST(FLOOR(PI()) AS INT)
        < CAST(FLOOR(E()) AS DECIMALV3(24,10)) AS ok''',
            '''SELECT 5.999999999999999999 / CAST(FLOOR(PI()) AS INT)
       < CAST(FLOOR(E()) AS DECIMALV3(24,10)) AS ok'''],
        ["case_4_1", '''''',
            '''SELECT CAST(IF(PI() > E(), 9007199254740991, PI()) AS BIGINT) AS n''',
            '''SELECT CAST(IF(PI() > E(), 9007199254740993, PI()) AS BIGINT) AS n'''],
        ["case_4_2", '''''',
            '''SELECT CAST(CASE WHEN PI() > E() THEN 9007199254740991
                  ELSE PI() END AS BIGINT) AS n''',
            '''SELECT CAST(CASE WHEN PI() > E() THEN 9007199254740993
                 ELSE PI() END AS BIGINT) AS n'''],
        ["case_4_3", '''''',
            '''SELECT CAST(NVL(NULLIF(PI(), PI()), 9007199254740991) AS BIGINT) AS n''',
            '''SELECT CAST(NVL(NULLIF(PI(), PI()), 9007199254740993) AS BIGINT) AS n'''],
        ["case_4_4", '''''',
            '''SELECT CAST(u.x AS BIGINT) AS n
 FROM (
   SELECT IF(PI() > E(), 9007199254740991, PI()) AS x
   UNION ALL
   SELECT 2 AS x
 ) u ORDER BY n''',
            '''SELECT CAST(u.x AS BIGINT) AS n
FROM (
  SELECT IF(PI() > E(), 9007199254740993, PI()) AS x
  UNION ALL
  SELECT 2 AS x
) u
ORDER BY n'''],
        ["case_4_5", '''SET enable_fold_constant_by_be = false;''',
            '''SELECT CAST(IF(PI() > E(), u.x, PI()) AS BIGINT) AS n
 FROM (
   SELECT 9007199254740991 AS x
   UNION ALL
   SELECT 2 AS x
 ) u ORDER BY n''',
            '''SELECT CAST(IF(PI() > E(), u.x, PI()) AS BIGINT) AS n
FROM (
  SELECT 9007199254740993 AS x
  UNION ALL
  SELECT 2 AS x
) u
ORDER BY n'''],
        ["case_5_1", '''SET enable_decimal256 = false;''',
            '''SELECT 9007199254740990 AS x FROM spm_frozen_type_t
 UNION ALL (
   SELECT 9007199254740991 AS x FROM spm_frozen_type_t
   UNION ALL
   SELECT 9007199254740992 AS x FROM spm_frozen_type_t
 )''',
            '''SELECT 'left' AS x FROM spm_frozen_type_t
UNION ALL (
  SELECT 9007199254740993 AS x FROM spm_frozen_type_t
  UNION ALL
  SELECT 1e40 AS x FROM spm_frozen_type_t
)'''],
        ["case_2_13_fixed", '''''',
            '''WITH v(x) AS (SELECT * FROM (VALUES (1.2)) t) SELECT x FROM v WHERE x < CAST(EXP(PI()) AS DECIMALV3(4,2))''',
            '''WITH v(x) AS (SELECT * FROM (VALUES (100.0)) t) SELECT x FROM v WHERE x < CAST(EXP(PI()) AS DECIMALV3(4,2))'''],
        ["case_2_12_alt", '''''',
            '''SELECT k FROM spm_frozen_type_t WHERE 1 < CAST(EXP(PI()+PI()) AS DECIMALV3(6,2)) ORDER BY k''',
            '''SELECT k FROM spm_frozen_type_t WHERE 600 < CAST(EXP(PI()+PI()) AS DECIMALV3(6,2)) ORDER BY k'''],
        ["case_extra_coalesce_null", '''''',
            '''SELECT CAST(COALESCE(NULLIF(PI(), PI()), 9007199254740991) AS BIGINT) AS n''',
            '''SELECT CAST(COALESCE(NULLIF(PI(), PI()), 9007199254740993) AS BIGINT) AS n'''],
        ["case_extra_ifnull_null", '''''',
            '''SELECT CAST(IFNULL(NULLIF(PI(), PI()), 9007199254740991) AS BIGINT) AS n''',
            '''SELECT CAST(IFNULL(NULLIF(PI(), PI()), 9007199254740993) AS BIGINT) AS n'''],
        ["case_extra_if_false", '''''',
            '''SELECT CAST(IF(PI() < E(), PI(), 9007199254740991) AS BIGINT) AS n''',
            '''SELECT CAST(IF(PI() < E(), PI(), 9007199254740993) AS BIGINT) AS n'''],
        ["case_extra_if_type", '''''',
            '''SELECT IF(PI() > E(), 9007199254740991, PI()) AS n''',
            '''SELECT IF(PI() > E(), 9007199254740993, PI()) AS n'''],
        ["case_extra_case_type", '''''',
            '''SELECT CASE WHEN PI() > E() THEN 1 ELSE PI() END AS n''',
            '''SELECT CASE WHEN PI() > E() THEN 1.5 ELSE PI() END AS n'''],
        ["case_extra_between", '''''',
            '''SELECT 1 BETWEEN CAST(FLOOR(PI()) / FLOOR(E()) AS DECIMALV3(5,2)) AND CAST(PI() AS DECIMALV3(5,2)) AS ok''',
            '''SELECT 1.5 BETWEEN CAST(FLOOR(PI()) / FLOOR(E()) AS DECIMALV3(5,2)) AND CAST(PI() AS DECIMALV3(5,2)) AS ok'''],
        ["case_extra_not_between", '''''',
            '''SELECT 1 NOT BETWEEN CAST(FLOOR(PI()) / FLOOR(E()) AS DECIMALV3(5,2)) AND CAST(PI() AS DECIMALV3(5,2)) AS ok''',
            '''SELECT 1.5 NOT BETWEEN CAST(FLOOR(PI()) / FLOOR(E()) AS DECIMALV3(5,2)) AND CAST(PI() AS DECIMALV3(5,2)) AS ok'''],
        ["case_extra_if_string", '''''',
            '''SELECT IF(PI()>E(),1,CAST(PI() AS STRING)) AS n''',
            '''SELECT IF(PI()>E(),1.5,CAST(PI() AS STRING)) AS n'''],
        ["case_extra_sum_pair", '''SET enable_decimal256=false; SET enable_fold_constant_by_be=true;''',
            '''SELECT SUM(x+LENGTH(CAST(PI() AS STRING))) AS a,SUM(x-LENGTH(CAST(E() AS STRING))) AS b FROM (SELECT 1 AS x UNION ALL SELECT 2 AS x) u''',
            '''SELECT SUM(x+LENGTH(CAST(PI() AS STRING))) AS a,SUM(x-LENGTH(CAST(E() AS STRING))) AS b FROM (SELECT 1e40 AS x UNION ALL SELECT -1e40 AS x) u'''],
        ["case_extra_range_eq", '''''',
            '''SELECT k FROM spm_frozen_type_t WHERE 1=CAST(EXP(PI()+PI()) AS DECIMALV3(6,2)) ORDER BY k''',
            '''SELECT k FROM spm_frozen_type_t WHERE 535.49=CAST(EXP(PI()+PI()) AS DECIMALV3(6,2)) ORDER BY k'''],
        ["case_extra_tiny_ne", '''''',
            '''SELECT k FROM spm_frozen_type_t WHERE 1<>CAST(EXP(PI()+PI()) AS DECIMALV3(6,2)) ORDER BY k''',
            '''SELECT k FROM spm_frozen_type_t WHERE 535.49<>CAST(EXP(PI()+PI()) AS DECIMALV3(6,2)) ORDER BY k'''],
    ]
    // Symmetric DECIMAL/DOUBLE comparison, explicit DOUBLE control, and non-nullability-driven
    // COALESCE reduction. Run the comparison variants under both FE and BE constant folding.
    def decimalBind = "SELECT 1 / CAST(FLOOR(PI()) AS INT) < CAST(FLOOR(E()) AS DECIMALV3(24,10)) AS ok"
    def decimalCaller = decimalBind.replace("1 /", "5.999999999999999999 /")
    def reverseBind = "SELECT CAST(FLOOR(E()) AS DECIMALV3(24,10)) > 1 / CAST(FLOOR(PI()) AS INT) AS ok"
    def reverseCaller = reverseBind.replace("1 /", "5.999999999999999999 /")
    ["false", "true"].each { fold ->
        String setup = "SET enable_fold_constant_by_be=${fold}"
        cases.add(["comparison_reverse_${fold}", setup, reverseBind, reverseCaller])
        cases.add(["comparison_double_${fold}", setup,
                decimalBind.replace("DECIMALV3(24,10)", "DOUBLE"),
                decimalCaller.replace("DECIMALV3(24,10)", "DOUBLE")])
        cases.add(["comparison_decimal_${fold}", setup, decimalBind, decimalCaller])
    }
    String nonnull = "SELECT CAST(COALESCE(k, PI()) AS BIGINT) AS n FROM spm_frozen_type_nonnull_t"
    cases.add(["nonnull_coalesce", "", nonnull, nonnull])
    // A left-associated chain can be flattened without changing pairwise type alignment.
    cases.add(["left_associated_union", "",
            "SELECT 9007199254740990 AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 9007199254740991 AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 9007199254740992 AS x FROM spm_frozen_type_t",
            "SELECT 'left' AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 9007199254740993 AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 1e40 AS x FROM spm_frozen_type_t"])
    // The parser balances five branches into ((A UNION B) UNION C) UNION (D UNION E).
    // C becomes STRING on the original left side, not DOUBLE alongside D and E.
    cases.add(["balanced_five_branch_union", "",
            "SELECT 9007199254740990 AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 9007199254740991 AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 9007199254740992 AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 9007199254740993 AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 9007199254740994 AS x FROM spm_frozen_type_t",
            "SELECT 'left' AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 9007199254740990 AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 9007199254740993 AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 1e40 AS x FROM spm_frozen_type_t"
                    + " UNION ALL SELECT 2e40 AS x FROM spm_frozen_type_t"])
    // INTERSECT is also sensitive to pairwise type alignment, even with constant rows.
    cases.add(["right_associated_intersect", "",
            "SELECT 1 AS x INTERSECT (SELECT 2 AS x INTERSECT SELECT CAST(3 AS DOUBLE) AS x)",
            "SELECT 9007199254740993 AS x INTERSECT (SELECT 9007199254740992 AS x"
                    + " INTERSECT SELECT CAST(9007199254740992 AS DOUBLE) AS x)"])
    cases.add(["left_associated_intersect", "",
            "SELECT 1 AS x INTERSECT SELECT 2 AS x INTERSECT SELECT CAST(3 AS DOUBLE) AS x",
            "SELECT 9007199254740993 AS x INTERSECT SELECT 9007199254740992 AS x"
                    + " INTERSECT SELECT CAST(9007199254740992 AS DOUBLE) AS x"])
    cases.add(["fixed_column_cross_type", "",
            "SELECT k FROM spm_frozen_type_t WHERE k < 2 ORDER BY k",
            "SELECT k FROM spm_frozen_type_t WHERE k < 3.25 ORDER BY k"])
    // Reproduced mixed comparison/IN coercions, plus the JOIN and subquery paths.
    def unifiedComparisons = [
        ["length_double",
            '''SELECT 1e40 < LENGTH(CAST(PI() AS STRING)) AS ok''',
            '''SELECT 16.999999999999999999 < LENGTH(CAST(PI() AS STRING)) AS ok'''],
        ["date_typed_string",
            """SELECT DATE '2024-01-01' < CAST(LENGTH(CAST(PI() AS STRING)) AS STRING) AS ok
                FROM spm_frozen_type_t""",
            """SELECT 16.999999999999999999 < CAST(LENGTH(CAST(PI() AS STRING)) AS STRING) AS ok
                FROM spm_frozen_type_t"""],
        ["predicate_operand",
            "SELECT k, 1e40 = (k IS NULL) AS ok FROM spm_frozen_type_t",
            "SELECT k, 0 = (k IS NULL) AS ok FROM spm_frozen_type_t"],
        ["boolean_double",
            '''SELECT 1e40 < (PI()>E()) AS ok''',
            '''SELECT 0.999999999999999999 < (PI()>E()) AS ok'''],
        ["string_double",
            '''SELECT 1e40 < CAST(PI() AS STRING) AS ok''',
            '''SELECT '20' < CAST(PI() AS STRING) AS ok'''],
        ["string_int",
            '''SELECT 1 < CAST(PI() AS STRING) AS ok''',
            '''SELECT '20' < CAST(PI() AS STRING) AS ok'''],
        ["array_int_double",
            '''SELECT ([1e40]) = (ARRAY(LENGTH(CAST(PI() AS STRING)))) AS ok''',
            '''SELECT ([17.000000000000000001]) = (ARRAY(LENGTH(CAST(PI() AS STRING)))) AS ok'''],
        ["array_string_double",
            '''SELECT ([1e40]) < (ARRAY(CAST(PI() AS STRING))) AS ok''',
            '''SELECT (['20']) < (ARRAY(CAST(PI() AS STRING))) AS ok'''],
        ["array_decimal_double",
            '''SELECT ([1e40]) = (ARRAY(CAST(PI() AS DECIMALV3(5,2)))) AS ok''',
            '''SELECT ([3.140000000000000001]) = (ARRAY(CAST(PI() AS DECIMALV3(5,2)))) AS ok'''],
        ["int_decimal_wide",
            '''SELECT (0.000000000000000000000000000001) > (LENGTH(CAST(PI() AS STRING))) AS ok''',
            '''SELECT (170141183460469231731687303715884105727) > (LENGTH(CAST(PI() AS STRING))) AS ok'''],
        ["boolean_int_string",
            '''SELECT (1) = ((PI()>E())) AS ok''',
            '''SELECT ('true') = ((PI()>E())) AS ok'''],
        ["in_length_double",
            '''SELECT LENGTH(CAST(PI() AS STRING)) IN (1e40) AS ok''',
            '''SELECT LENGTH(CAST(PI() AS STRING)) IN (16.999999999999999999) AS ok'''],
        ["mixed_in",
            '''SELECT g, 1e40 IN (g, PI()) AS ok FROM spm_frozen_comparison_outer ORDER BY g''',
            '''SELECT g, 1.999999999999999999 IN (g, PI()) AS ok FROM spm_frozen_comparison_outer ORDER BY g'''],
        ["mixed_not_in",
            '''SELECT g, 1e40 NOT IN (g, PI()) AS ok FROM spm_frozen_comparison_outer ORDER BY g''',
            '''SELECT g, 1.999999999999999999 NOT IN (g, PI()) AS ok FROM spm_frozen_comparison_outer ORDER BY g'''],
        ["correlated_not_in",
            '''SELECT o.g, o.s FROM spm_frozen_comparison_outer o WHERE o.s NOT IN (SELECT i.k FROM spm_frozen_comparison_inner i WHERE i.g=o.g) ORDER BY o.g''',
            '''SELECT o.g, o.s FROM spm_frozen_comparison_outer o WHERE o.s NOT IN (SELECT i.k FROM spm_frozen_comparison_inner i WHERE i.g=o.g) ORDER BY o.g'''],
        ["mixed_hash_join",
            '''SELECT o.g, i.k FROM spm_frozen_comparison_outer o JOIN spm_frozen_comparison_inner i ON o.s=i.k ORDER BY o.g, i.k''',
            '''SELECT o.g, i.k FROM spm_frozen_comparison_outer o JOIN spm_frozen_comparison_inner i ON o.s=i.k ORDER BY o.g, i.k'''],
        ["scalar_subquery",
            '''SELECT g, 1e40 < (SELECT LENGTH(CAST(PI() AS STRING))) AS ok
                FROM spm_frozen_comparison_outer ORDER BY g''',
            '''SELECT g, 16.999999999999999999 < (SELECT LENGTH(CAST(PI() AS STRING))) AS ok
                FROM spm_frozen_comparison_outer ORDER BY g'''],
        ["in_subquery",
            '''SELECT o.g, o.g + 1e40 IN (SELECT i.k FROM spm_frozen_comparison_inner i) AS ok
                FROM spm_frozen_comparison_outer o ORDER BY o.g''',
            '''SELECT o.g, o.g + 2.999999999999999999 IN (SELECT i.k FROM spm_frozen_comparison_inner i) AS ok
                FROM spm_frozen_comparison_outer o ORDER BY o.g'''],
        ["correlated_dynamic",
            '''SELECT a.g, a.k FROM spm_frozen_comparison_inner a
                WHERE COALESCE(1,a.k) NOT IN (SELECT b.k FROM spm_frozen_comparison_inner b WHERE b.g=a.g)
                ORDER BY a.g,a.k''',
            '''SELECT a.g, a.k FROM spm_frozen_comparison_inner a
                WHERE COALESCE('bad',a.k) NOT IN (SELECT b.k FROM spm_frozen_comparison_inner b WHERE b.g=a.g)
                ORDER BY a.g,a.k'''],
        ["nullsafe_dynamic",
            '''SELECT g, COALESCE(1,k) <=> k AS ok FROM spm_frozen_comparison_inner ORDER BY g''',
            '''SELECT g, COALESCE('bad',k) <=> k AS ok FROM spm_frozen_comparison_inner ORDER BY g'''],
    ]
    sql "SET decimal_overflow_scale=6"
    ["false", "true"].each { fold ->
        unifiedComparisons.each { comparison ->
            cases.add(["unified_${comparison[0]}_${fold}",
                    "SET enable_strict_cast=false; SET enable_fold_constant_by_be=${fold}",
                    comparison[1], comparison[2]])
        }
    }
    // With 38 digits, freezing the inferred NULL type rounds 0.30864197275 up to
    // 0.308641973. COUNT hides the change in the intermediate multiplication type.
    [
        fixed_null_case: "CASE WHEN k=1 THEN @value WHEN k=3 THEN 0.25 ELSE NULL END",
        fixed_null_then: "CASE WHEN k<>1 THEN NULL ELSE @value END",
        fixed_null_if: "IF(k=1,@value,NULL)",
        fixed_null_explicit: "CASE WHEN k=1 THEN @value WHEN k=3 THEN 0.25 ELSE CAST(NULL AS DECIMAL(5,2)) END"
    ].each { tag, expression ->
        String template = """SELECT COUNT(*) AS n FROM spm_frozen_type_t
            WHERE (${expression}) * CAST(1.234567891 AS DECIMAL(35,9)) >= 0.308641973"""
        cases.add([tag, "SET decimal_overflow_scale=6",
                template.replace("@value", "1"), template.replace("@value", "0.25")])
    }
    cases.each { entry ->
        sql "SET enable_decimal256=false"
        sql "SET enable_fold_constant_by_be=false"
        entry[1].split(";").findAll { !it.trim().isEmpty() }.each { sql it }
        verify(entry[0], entry[2], entry[3])
    }

    assertTrue(verifiedTags.containsAll(rejectedCaptures))
    assertTrue(verifiedTags.containsAll(variantMisses))

    // Distinguish the required replay shape from a bare string, a fixed temporal
    // conversion, and a predicate whose parentheses were lost during rendering.
    sql "SET enable_spm_rewrite=false"
    qt_date_typed_string_controls """
        SELECT k, 16.999999999999999999 < CAST('17' AS TEXT) AS typed,
            16.999999999999999999 < '17' AS bare,
            16.999999999999999999 < CAST(CAST('17' AS TEXT) AS DATETIMEV2(6)) AS fixed_date
        FROM spm_frozen_type_t ORDER BY k
    """
    qt_predicate_operand_controls """
        SELECT k, 0 = (k IS NULL) AS correct_parentheses,
            0 = k IS NULL AS no_parentheses, (0 = k) IS NULL AS wrong_parentheses
        FROM spm_frozen_type_t ORDER BY k
    """

    // Calendar-range narrowing to TIMESTAMP_NS is strict even when strict CAST is disabled.
    // The comparison's implicit cast is regenerated with the caller's operands.
    sql "SET enable_strict_cast=false"
    sql "SET enable_fold_constant_by_be=false"
    String temporalBind = """SELECT CAST('2024-02-29 12:34:56.123456789' AS TIMESTAMP_NS)
        < CAST('2024-03-01 00:00:00' AS DATETIMEV2(6)) AS ok"""
    String temporalCaller = temporalBind.replace("2024-03-01 00:00:00", "2024-02-29 12:34:56.123456")
    verify("unified_temporal_range", temporalBind, temporalCaller)

    String overflow = temporalBind.replace("2024-03-01 00:00:00", "9999-12-31 23:59:59.999999")
    sql "SET enable_spm_rewrite=false"
    test {
        sql overflow
        exception "outside Int64 epoch nanosecond range"
    }
    long temporalId = sql('CREATE GLOBAL BASELINE PLAN "' + temporalBind + '"')[0][0] as Long
    try {
        assertTrue(sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */') FROM __internal_schema.spm_baselines WHERE id=${temporalId}")[0][0]
            .toString() in ["1", "true"])
        sql "SET enable_spm_rewrite=true"
        assertTrue(sql("EXPLAIN ${temporalCaller}").toString().contains("SPM baseline hit: id=${temporalId},"))
        test {
            sql overflow
            exception "outside Int64 epoch nanosecond range"
        }
    } finally {
        sql "DROP BASELINE PLAN ${temporalId}"
    }
}
