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

suite("test_short_key_string_prefix", "p0") {
    // Small single-bucket tables deliberately isolate ShortKey from other indexes.
    sql "DROP TABLE IF EXISTS short_key_prefix_values"
    sql """CREATE TABLE short_key_prefix_values (
        k VARCHAR(8) NULL, id INT, pattern VARCHAR(16), v VARCHAR(32))
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='1')"""
    sql """INSERT INTO short_key_prefix_values VALUES
        (NULL,0,NULL,'abc'),('',1,'abc%','abc'),('abb',2,'abc%','abc'),
        ('abc',3,'abc%','abc'),('abc1',4,'abc%','abc'),('abcXtail',5,'abc%tail','abc'),
        ('abcYrest',6,'abc%tail','abc'),('abd',7,'abc%','abc'),('ab%c1',8,'abc%','abc'),
        ('ab_c1',9,'abc%','abc'),(unhex('61625c6331'),10,'abc%','abc'),
        ('中文',11,'中文%','abc'),('éclair',12,'é%','abc'),('ÿone',13,'ÿ%','abc'),
        ('abc12345',14,'abc%','abc'),('abc ',15,'abc%','abc'),
        ('abc1',16,'abc%','abc'),('abc1',16,'abc%','abc')"""
    for (boolean pushdown : [false, true]) {
        sql "SET enable_function_pushdown = ${pushdown}"
        "order_qt_like_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE 'abc%'")
        "order_qt_suffix_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE 'abc%tail'")
        "order_qt_under_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE 'abc_tail'")
        "order_qt_escaped_percent_${pushdown}"("""SELECT id,hex(k) FROM short_key_prefix_values
            WHERE k LIKE concat('ab',char(92),'%c%')""")
        "order_qt_escaped_under_${pushdown}"("""SELECT id,hex(k) FROM short_key_prefix_values
            WHERE k LIKE concat('ab',char(92),'_c%')""")
        "order_qt_escaped_slash_${pushdown}"("""SELECT id,hex(k) FROM short_key_prefix_values
            WHERE k LIKE concat('ab',char(92),char(92),'c%')""")
        "order_qt_custom_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE 'ab^_c%' ESCAPE '^'")
        "order_qt_starts_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with(k,'abc')")
    }
    order_qt_reference "SELECT id,hex(k) FROM short_key_prefix_values WHERE id IN (3,4,5,6,14,15,16)"
    order_qt_suffix_reference "SELECT id,hex(k) FROM short_key_prefix_values WHERE id=5"
    order_qt_unicode "SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with(k,'ÿ') OR k LIKE '中文%' OR k LIKE 'é%'"
    order_qt_null "SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE NULL OR starts_with(k,NULL)"
    order_qt_empty "SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with(k,'')"
    order_qt_wildcard "SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE '%'"
    order_qt_no_prefix "SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE '%tail' OR k LIKE '_bc%'"
    order_qt_not "SELECT id,hex(k) FROM short_key_prefix_values WHERE NOT(k LIKE 'abc%tail')"
    order_qt_or "SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE 'abc%tail' OR id=7"
    order_qt_dynamic "SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE pattern"
    order_qt_reverse "SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with('abc1',k)"
    order_qt_nonkey "SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with(v,'abc')"
    order_qt_expr "SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with(concat(k,'x'),'abc')"
    order_qt_intersection "SELECT id,hex(k) FROM short_key_prefix_values WHERE k>='abc1' AND k<'abcY' AND k LIKE 'abc%tail'"
    // Exceed the scan-key cap: the prefix can narrow the coalesced scope but
    // must not turn it into more point seeks or replace the original IN filter.
    sql "SET max_scan_key_num = 2"
    try {
        order_qt_fixed "SELECT id,hex(k) FROM short_key_prefix_values WHERE k IN ('abb','abc1','abcXtail','abd') AND starts_with(k,'abc')"
    } finally {
        sql "SET max_scan_key_num = default"
    }
    order_qt_multiple "SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with(k,'abc') AND starts_with(k,'abc1')"
    order_qt_contradiction "SELECT id,hex(k) FROM short_key_prefix_values WHERE k>='abd' AND starts_with(k,'abc')"
    order_qt_null_intersection "SELECT id,hex(k) FROM short_key_prefix_values WHERE k IS NULL AND starts_with(k,'abc')"
    order_qt_exact_length "SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with(k,'abc12345')"
    order_qt_over_length "SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with(k,'abc123456')"
    sql "SET enable_expr_zonemap_filter = true"
    order_qt_zonemap "SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with(k,'abc')"

    sql "DROP TABLE IF EXISTS short_key_prefix_pages"
    sql """CREATE TABLE short_key_prefix_pages(k VARCHAR(32),id BIGINT,payload VARCHAR(128))
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='1','storage_page_size'='4096',
                   'disable_auto_compaction'='true')"""
    sql """INSERT INTO short_key_prefix_pages SELECT
        concat(element_at(['aaa','aba','abb','abc','abd','bba','yaa','zzz'],cast(number DIV 4096+1 AS INT)),
               lpad(cast(number AS STRING),8,'0'),if(number%2=0,'tail','other')),
        number,md5(cast(number AS STRING)) FROM numbers('number'='32768')"""
    sql "sync"
    sql "SET enable_profile = true"
    sql "SET profile_level = 2"
    sql "SET enable_function_pushdown = false"
    sql "SET enable_expr_zonemap_filter = false"
    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"
    sql "SET enable_condition_cache = false"
    sql "SET enable_count_on_index_pushdown = false"
    String unicodeToken = "prefix_unicode_${UUID.randomUUID()}"
    order_qt_unicode_seek """/* ${unicodeToken} */ SELECT id,hex(k)
        FROM short_key_prefix_values WHERE k LIKE 'é%'"""
    checkProfileCounters(unicodeToken,['RowsKeyRangeFiltered'],[])

    sql "DROP TABLE IF EXISTS short_key_prefix_mow"
    sql """CREATE TABLE short_key_prefix_mow(k VARCHAR(32),id BIGINT)
        UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES('replication_num'='1','enable_unique_key_merge_on_write'='true',
                   'disable_auto_compaction'='true')"""
    sql """INSERT INTO short_key_prefix_mow SELECT
        concat(element_at(['abb','abc','abd','zzz'],cast(number DIV 1024+1 AS INT)),
               lpad(cast(number AS STRING),8,'0')),number FROM numbers('number'='4096')"""
    sql "INSERT INTO short_key_prefix_mow VALUES ('abc00001024', 9000), ('abd00002048', 9001)"
    sql "sync"
    String mowToken = "prefix_mow_${UUID.randomUUID()}"
    qt_mow """/* ${mowToken} */ SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_mow WHERE starts_with(k,'abc')"""
    checkProfileCounters(mowToken,['RowsKeyRangeFiltered'],[])
    for (def item : [like: "k LIKE 'abc%'", suffix: "k LIKE 'abc%tail'",
                     starts: "starts_with(k,'abc')", explicit: "k>='abc' AND k<'abd'"]) {
        String token = "prefix_${UUID.randomUUID()}"
        "qt_pages_${item.key}"("""/* ${token} */ SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
            FROM short_key_prefix_pages WHERE ${item.value}""")
        checkProfileCounters(token,['RowsKeyRangeFiltered'],['RowsInvertedIndexFiltered','RowsBloomFilterFiltered'])
    }
    qt_pages_reference """SELECT COUNT(*),SUM(id),MIN(k),MAX(k) FROM short_key_prefix_pages
        WHERE id>=12288 AND id<16384"""
    qt_pages_suffix_reference """SELECT COUNT(*),SUM(id),MIN(k),MAX(k) FROM short_key_prefix_pages
        WHERE id>=12288 AND id<16384 AND id%2=0"""
    String noPrefixToken = "prefix_negative_${UUID.randomUUID()}"
    qt_pages_no_prefix """/* ${noPrefixToken} */ SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_pages WHERE k LIKE '%tail'"""
    checkProfileCounters(noPrefixToken,[],['RowsKeyRangeFiltered'])
    qt_pages_no_prefix_reference """SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_pages WHERE id%2=0"""

    sql "DROP TABLE IF EXISTS short_key_prefix_compound"
    sql """CREATE TABLE short_key_prefix_compound(tenant INT,k VARCHAR(32),id BIGINT)
        DUPLICATE KEY(tenant,k) DISTRIBUTED BY HASH(tenant) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='2','disable_auto_compaction'='true')"""
    sql """INSERT INTO short_key_prefix_compound SELECT number DIV 8192+1,
        concat(element_at(['aaa','aba','abb','abc','abd','bba','yaa','zzz'],cast((number%8192) DIV 1024+1 AS INT)),
               lpad(cast(number AS STRING),8,'0'),if(number%2=0,'tail','other')),
        number FROM numbers('number'='32768')"""
    sql "sync"
    String compoundToken = "prefix_compound_${UUID.randomUUID()}"
    qt_compound """/* ${compoundToken} */ SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_compound WHERE tenant=2 AND k LIKE 'abc%tail'"""
    def compoundProfile = checkProfileCounters(compoundToken,['RowsKeyRangeFiltered'],[])
    String tenantToken = "prefix_tenant_control_${UUID.randomUUID()}"
    qt_compound_tenant """/* ${tenantToken} */ SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_compound WHERE tenant=2"""
    def tenantProfile = checkProfileCounters(tenantToken,['RowsKeyRangeFiltered'],[])
    // Profiles may include both merged and per-instance counters, so compare the
    // largest reported count, not the sum of repeated values.
    def keyRowsFiltered = { String profile ->
        def values = (profile =~ /(?m)^\s*-\s*RowsKeyRangeFiltered:\s*([0-9,.]+)([KMB]?)(?:\s*\(([0-9,]+)\))?/)
        values.collect { m ->
            m[3] ? new BigDecimal(m[3].replace(',', '')) :
                new BigDecimal(m[1].replace(',', '')) * (['K': 1000, 'M': 1000000, 'B': 1000000000][m[2]] ?: 1)
        }.max()
    }
    assertTrue(keyRowsFiltered(compoundProfile) > keyRowsFiltered(tenantProfile))
    qt_compound_reference """SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_compound WHERE id>=11264 AND id<12288 AND id%2=0"""
    qt_compound_starts """SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_compound WHERE tenant=2 AND starts_with(k,'abc')"""
    qt_compound_explicit """SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_compound WHERE tenant=2 AND k>='abc' AND k<'abd'"""
    order_qt_compound_in """SELECT tenant,COUNT(*),SUM(id) FROM short_key_prefix_compound
        WHERE tenant IN (1,3) AND k LIKE 'abc%' GROUP BY tenant"""
    qt_compound_missing_left """SELECT COUNT(*),SUM(id) FROM short_key_prefix_compound WHERE k LIKE 'abc%'"""
    qt_compound_left_range """SELECT COUNT(*),SUM(id) FROM short_key_prefix_compound
        WHERE tenant>=2 AND tenant<4 AND starts_with(k,'abc')"""

    sql "DROP TABLE IF EXISTS short_key_prefix_long_leading"
    sql """CREATE TABLE short_key_prefix_long_leading(tenant VARCHAR(1024),k VARCHAR(32),id INT)
        DUPLICATE KEY(tenant,k) DISTRIBUTED BY HASH(tenant) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='1','disable_auto_compaction'='true')"""
    sql """INSERT INTO short_key_prefix_long_leading SELECT
        concat(repeat('a',590),lpad(cast(number DIV 1024 AS STRING),10,'0')),
        if(number%3=0,'abc-tail','zzz'),number FROM numbers('number'='8192')"""
    sql "sync"
    String longTenantToken = "prefix_long_tenant_${UUID.randomUUID()}"
    qt_long_leading_tenant """/* ${longTenantToken} */ SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
        FROM short_key_prefix_long_leading WHERE tenant=concat(repeat('a',590),'0000000003')"""
    def longTenantProfile = checkProfileCounters(longTenantToken,['RowsKeyRangeFiltered'],[])
    for (boolean pushdown : [false, true]) {
        sql "SET enable_function_pushdown = ${pushdown}"
        String longToken = "prefix_long_${UUID.randomUUID()}"
        "qt_long_leading_${pushdown}"("""/* ${longToken} */ SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
            FROM short_key_prefix_long_leading
            WHERE tenant=concat(repeat('a',590),'0000000003') AND k LIKE 'abc%'""")
        def longProfile = checkProfileCounters(longToken,['RowsKeyRangeFiltered'],[])
        // The leading tenant seek already prunes rows even if the suffix bound is lost.
        assertTrue(keyRowsFiltered(longProfile) > keyRowsFiltered(longTenantProfile))
        "qt_long_leading_reversed_${pushdown}"("""SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
            FROM short_key_prefix_long_leading WHERE starts_with(k,'abc')
              AND tenant=concat(repeat('a',590),'0000000003')""")
        "qt_long_leading_reference_${pushdown}"("""SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
            FROM short_key_prefix_long_leading WHERE id>=3072 AND id<4096 AND id%3=0""")
    }

    sql "DROP TABLE IF EXISTS short_key_prefix_budget"
    sql """CREATE TABLE short_key_prefix_budget(k VARCHAR(256),id INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='1')"""
    sql """INSERT INTO short_key_prefix_budget VALUES
        ('abc-tail',0),(concat(repeat('a',128),'tail'),1),
        (concat(repeat('a',129),'tail'),2),('ab_c-tail',3),('zzz',4),(NULL,5)"""
    sql "SET enable_reserve_memory = false"
    sql "SET enable_fold_constant_by_be = false"
    try {
        // Inferred bounds must stay in string inline storage in every reader copy.
        // Longer prefixes retain their ordinary scope and exact row predicate.
        for (def item : [inline: 15, heap: 16]) {
            String token = "prefix_inline_budget_${UUID.randomUUID()}"
            "order_qt_budget_${item.key}"("""/* ${token} */ SELECT id
                FROM short_key_prefix_budget WHERE starts_with(k,repeat('a',${item.value}))""")
            checkProfileCounters(token, item.key == 'inline' ? ['RowsKeyRangeFiltered'] : [],
                                 item.key == 'inline' ? [] : ['RowsKeyRangeFiltered'])
        }
        order_qt_budget_starts_at """SELECT id FROM short_key_prefix_budget
            WHERE starts_with(k,repeat('a',128))"""
        order_qt_budget_starts_over """SELECT id FROM short_key_prefix_budget
            WHERE starts_with(k,repeat('a',129))"""
        order_qt_budget_like_at """SELECT id FROM short_key_prefix_budget
            WHERE k LIKE concat(repeat('a',128),'%tail')"""
        order_qt_budget_like_over """SELECT id FROM short_key_prefix_budget
            WHERE k LIKE concat(repeat('a',129),'%tail')"""
        order_qt_budget_custom_over """SELECT id FROM short_key_prefix_budget
            WHERE k LIKE concat(repeat('a',129),'%tail') ESCAPE '^'"""
        order_qt_budget_like_suffix """SELECT id FROM short_key_prefix_budget
            WHERE k LIKE concat('abc%',repeat('%',2048))"""
        order_qt_budget_custom_suffix """SELECT id FROM short_key_prefix_budget
            WHERE k LIKE concat('ab^_c%',repeat('%',2048)) ESCAPE '^'"""
        // Above FE's repeat-folding threshold: the BE evaluates the generated constant.
        qt_budget_generated """SELECT COUNT(*) FROM short_key_prefix_budget
            WHERE starts_with(k,repeat('a',1048577))"""
    } finally {
        sql "SET enable_reserve_memory = default"
        sql "SET enable_fold_constant_by_be = default"
    }

    // A whole BIGINT or NULL-only leading scope leaves the suffix as a row filter,
    // even with a large scan-key cap.
    sql "DROP TABLE IF EXISTS short_key_prefix_unsplit"
    sql """CREATE TABLE short_key_prefix_unsplit (k0 BIGINT NULL, k VARCHAR(16), id INT)
        DUPLICATE KEY(k0,k) DISTRIBUTED BY HASH(k0) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='2')"""
    sql """INSERT INTO short_key_prefix_unsplit VALUES
        (NULL,'abc0',0),(1,'abc1',1),(2,'zzz',2),(3,'abc3',3)"""
    sql "SET max_scan_key_num = 1000000"
    sql "SET exec_mem_limit = 268435456"
    try {
        order_qt_unsplit_bigint """SELECT k0,k,id FROM short_key_prefix_unsplit
            WHERE k LIKE 'abc%'"""
        order_qt_unsplit_null """SELECT k0,k,id FROM short_key_prefix_unsplit
            WHERE k0 IS NULL AND starts_with(k,'abc')"""
    } finally {
        sql "SET max_scan_key_num = default"
        sql "SET exec_mem_limit = default"
    }

    // Wide unsigned128 leading keys must keep their single unsplit scope, with
    // and without an inferred VARCHAR suffix range.
    sql "DROP TABLE IF EXISTS short_key_prefix_ipv6"
    sql """CREATE TABLE short_key_prefix_ipv6 (k0 IPV6 NULL, k VARCHAR(16), id INT)
        DUPLICATE KEY(k0,k) DISTRIBUTED BY HASH(k0) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='2')"""
    sql """INSERT INTO short_key_prefix_ipv6 VALUES
        (NULL,'abc-null',0),('::','abc-zero',1),('::1','zzz',2),
        ('8000::','abc-high',3),('ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff','abc-max',4)"""
    sql "DROP TABLE IF EXISTS short_key_prefix_uuid"
    sql """CREATE TABLE short_key_prefix_uuid (k0 UUID NULL, k VARCHAR(16), id INT)
        DUPLICATE KEY(k0,k) DISTRIBUTED BY HASH(k0) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='2')"""
    sql """INSERT INTO short_key_prefix_uuid VALUES
        (NULL,'abc-null',0),('00000000-0000-0000-0000-000000000000','abc-zero',1),
        ('00000000-0000-0000-0000-000000000001','zzz',2),
        ('80000000-0000-0000-0000-000000000000','abc-high',3),
        ('ffffffff-ffff-ffff-ffff-ffffffffffff','abc-max',4)"""
    sql "SET max_scan_key_num = 48"
    try {
        order_qt_ipv6_whole "SELECT k0,k,id FROM short_key_prefix_ipv6"
        order_qt_ipv6_prefix "SELECT k0,k,id FROM short_key_prefix_ipv6 WHERE k LIKE 'abc%'"
        order_qt_ipv6_nonnull """SELECT k0,k,id FROM short_key_prefix_ipv6
            WHERE k0 IS NOT NULL AND starts_with(k,'abc')"""
        order_qt_ipv6_null """SELECT k0,k,id FROM short_key_prefix_ipv6
            WHERE k0 IS NULL AND starts_with(k,'abc')"""
        order_qt_uuid_whole "SELECT k0,k,id FROM short_key_prefix_uuid"
        order_qt_uuid_prefix "SELECT k0,k,id FROM short_key_prefix_uuid WHERE k LIKE 'abc%'"
        order_qt_uuid_nonnull """SELECT k0,k,id FROM short_key_prefix_uuid
            WHERE k0 IS NOT NULL AND starts_with(k,'abc')"""
        order_qt_uuid_null """SELECT k0,k,id FROM short_key_prefix_uuid
            WHERE k0 IS NULL AND starts_with(k,'abc')"""
    } finally {
        sql "SET max_scan_key_num = default"
    }

}
