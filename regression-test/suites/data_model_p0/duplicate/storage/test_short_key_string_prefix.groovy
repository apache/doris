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
    sql "SET enable_short_key_string_prefix_pruning = true"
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
    // These must be visible in the FE plan, before the scan operator sees the predicates.
    explain {
        sql "SELECT k FROM short_key_prefix_values WHERE k LIKE 'abc%'"
        contains ">= 'abc'"
        contains "< 'abd'"
        notContains "like 'abc%'"
    }
    explain {
        sql "SELECT k FROM short_key_prefix_values WHERE starts_with(k, 'abc')"
        contains ">= 'abc'"
        contains "< 'abd'"
        notContains "starts_with("
    }
    explain {
        sql "SELECT k FROM short_key_prefix_values WHERE k LIKE 'abc%tail'"
        contains ">= 'abc'"
        contains "< 'abd'"
        contains "like 'abc%tail'"
    }

    for (boolean pushdown : [false, true]) {
        sql "SET enable_function_pushdown = ${pushdown}"
        "order_qt_like_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE 'abc%'")
        "order_qt_scope_collapse_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE k <= 'abc' AND k LIKE 'abc%'")
        "order_qt_suffix_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE 'abc%tail'")
        "order_qt_under_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE 'abc_tail'")
        "order_qt_escaped_percent_${pushdown}"("""SELECT id,hex(k) FROM short_key_prefix_values
            WHERE k LIKE concat('ab',char(92),'%c%')""")
        "order_qt_escaped_under_${pushdown}"("""SELECT id,hex(k) FROM short_key_prefix_values
            WHERE k LIKE concat('ab',char(92),'_c%')""")
        "order_qt_escaped_slash_${pushdown}"("""SELECT id,hex(k) FROM short_key_prefix_values
            WHERE k LIKE concat('ab',char(92),char(92),'c%')""")
        "order_qt_custom_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE k LIKE 'ab^_c%' ESCAPE '^'")
        "order_qt_explicit_backslash_escape_${pushdown}"("""SELECT id,hex(k) FROM short_key_prefix_values
            WHERE k LIKE unhex('61625c5c2525') ESCAPE '\\\\'""")
        "order_qt_starts_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_values WHERE starts_with(k,'abc')")
    }
    sql "SET enable_function_pushdown = default"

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
    checkProfileCounters(unicodeToken, ['RowsKeyRangeFiltered'], [])

    def counterMax = { String profile, String name ->
        def values = (profile =~ /(?m)^\s*-\s*${name}:\s*([0-9,.]+)([KMB]?)(?:\s*\(([0-9,]+)\))?/)
        values.collect { m ->
            m[3] ? new BigDecimal(m[3].replace(',', '')) :
                new BigDecimal(m[1].replace(',', '')) * (['K': 1000, 'M': 1000000, 'B': 1000000000][m[2]] ?: 1)
        }.max()
    }
    // Daily/RQG fuzzy runs on even days inject random ORDER BY cluster keys on MoW tables
    // (Config.random_add_order_by_keys_for_mow), which causes OlapScanNode to clear key
    // metadata and SegmentIterator to bypass key seeks. Guard positive RowsKeyRangeFiltered
    // assertions on MoW fixtures accordingly while always checking exact query results.
    def hasClusterKey = { String tableName ->
        sql("SHOW CREATE TABLE ${tableName}")[0][1].toString().contains("ORDER BY (")
    }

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
    if (!hasClusterKey("short_key_prefix_mow")) {
        checkProfileCounters(mowToken, ['RowsKeyRangeFiltered'], [])
    }

    for (def item : [like: "k LIKE 'abc%'", suffix: "k LIKE 'abc%tail'",
                     starts: "starts_with(k,'abc')", explicit: "k>='abc' AND k<'abd'"]) {
        String token = "prefix_${UUID.randomUUID()}"
        "qt_pages_${item.key}"("""/* ${token} */ SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
            FROM short_key_prefix_pages WHERE ${item.value}""")
        checkProfileCounters(token, ['RowsKeyRangeFiltered'], ['RowsInvertedIndexFiltered', 'RowsBloomFilterFiltered'])
    }
    qt_pages_reference """SELECT COUNT(*),SUM(id),MIN(k),MAX(k) FROM short_key_prefix_pages
        WHERE id>=12288 AND id<16384"""
    qt_pages_suffix_reference """SELECT COUNT(*),SUM(id),MIN(k),MAX(k) FROM short_key_prefix_pages
        WHERE id>=12288 AND id<16384 AND id%2=0"""

    String noPrefixToken = "prefix_negative_${UUID.randomUUID()}"
    qt_pages_no_prefix """/* ${noPrefixToken} */ SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_pages WHERE k LIKE '%tail'"""
    checkProfileCounters(noPrefixToken, [], ['RowsKeyRangeFiltered'])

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
    def compoundProfile = checkProfileCounters(compoundToken, ['RowsKeyRangeFiltered'], [])
    String tenantToken = "prefix_tenant_control_${UUID.randomUUID()}"
    qt_compound_tenant """/* ${tenantToken} */ SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_compound WHERE tenant=2"""
    def tenantProfile = checkProfileCounters(tenantToken, ['RowsKeyRangeFiltered'], [])
    assertTrue(counterMax(compoundProfile, 'RowsKeyRangeFiltered') > counterMax(tenantProfile, 'RowsKeyRangeFiltered'))

    qt_compound_starts """SELECT COUNT(*),SUM(id),MIN(k),MAX(k)
        FROM short_key_prefix_compound WHERE tenant=2 AND starts_with(k,'abc')"""
    order_qt_compound_in """SELECT tenant,COUNT(*),SUM(id) FROM short_key_prefix_compound
        WHERE tenant IN (1,3) AND k LIKE 'abc%' GROUP BY tenant"""
    qt_compound_missing_left """SELECT COUNT(*),SUM(id) FROM short_key_prefix_compound WHERE k LIKE 'abc%'"""
    qt_compound_left_range """SELECT COUNT(*),SUM(id) FROM short_key_prefix_compound
        WHERE tenant>=2 AND tenant<4 AND starts_with(k,'abc')"""

    // Long prefixes (>15 bytes, 36-byte UUIDs, and >128 bytes truncated to 128) all prune.
    sql "DROP TABLE IF EXISTS short_key_prefix_long"
    sql """CREATE TABLE short_key_prefix_long(k VARCHAR(256),id INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='1','disable_auto_compaction'='true')"""
    sql """INSERT INTO short_key_prefix_long VALUES
        ('abc-tail',0),(concat(repeat('a',128),'tail'),1),
        (concat(repeat('a',129),'tail'),2),('ab_c-tail',3),
        ('550e8400-e29b-41d4-a716-446655440000-row',4),('zzz',5),(NULL,6)"""
    sql "sync"

    for (def item : [len15: 15, len16: 16, len128: 128, len129_truncated: 129]) {
        String token = "prefix_long_${item.key}_${UUID.randomUUID()}"
        "order_qt_long_${item.key}"("""/* ${token} */ SELECT id
            FROM short_key_prefix_long WHERE starts_with(k,repeat('a',${item.value}))""")
        checkProfileCounters(token, ['RowsKeyRangeFiltered'], [])
    }
    String uuidToken = "prefix_uuid_${UUID.randomUUID()}"
    order_qt_long_uuid """/* ${uuidToken} */ SELECT id FROM short_key_prefix_long
        WHERE k LIKE '550e8400-e29b-41d4-a716-446655440000%'"""
    checkProfileCounters(uuidToken, ['RowsKeyRangeFiltered'], [])

    String customLongToken = "prefix_custom_long_${UUID.randomUUID()}"
    order_qt_long_custom_suffix """/* ${customLongToken} */ SELECT id FROM short_key_prefix_long
        WHERE k LIKE concat('ab^_c%',repeat('%',2048)) ESCAPE '^'"""
    checkProfileCounters(customLongToken, [], ['RowsKeyRangeFiltered'])

    order_qt_long_like_128 """SELECT id FROM short_key_prefix_long
        WHERE k LIKE concat(repeat('a',128),'%tail')"""
    order_qt_long_like_129 """SELECT id FROM short_key_prefix_long
        WHERE k LIKE concat(repeat('a',129),'%tail')"""
    order_qt_long_custom_129 """SELECT id FROM short_key_prefix_long
        WHERE k LIKE concat(repeat('a',129),'%tail') ESCAPE '^'"""
    qt_long_generated """SELECT COUNT(*) FROM short_key_prefix_long
        WHERE starts_with(k,repeat('a',1048577))"""

    // Several 1024-row blocks share the same 20 indexed VARCHAR bytes. The 44-byte
    // prefix matches ids 1020..2059, crossing both the 1024 and 2048 boundaries.
    sql "DROP TABLE IF EXISTS short_key_prefix_long_blocks"
    sql """CREATE TABLE short_key_prefix_long_blocks(k VARCHAR(256),id INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='1','disable_auto_compaction'='true')"""
    sql """INSERT INTO short_key_prefix_long_blocks SELECT
        CASE
            WHEN number < 1020 THEN concat(repeat('a',40),'0000',lpad(cast(number AS STRING),6,'0'))
            WHEN number < 2060 THEN concat(repeat('a',40),'1111',lpad(cast(number AS STRING),6,'0'))
            WHEN number < 3072 THEN concat(repeat('a',40),'2222',lpad(cast(number AS STRING),6,'0'))
            WHEN number < 4100 THEN concat(repeat('b',128),'0',lpad(cast(number AS STRING),6,'0'))
            WHEN number < 5120 THEN concat(repeat('b',128),'1',lpad(cast(number AS STRING),6,'0'))
            ELSE concat(repeat('z',40),'9999',lpad(cast(number AS STRING),6,'0'))
        END,
        cast(number AS INT)
        FROM numbers('number'='6144')"""
    sql "sync"

    String cross44LikeToken = "prefix_cross44_like_${UUID.randomUUID()}"
    qt_long_blocks_cross44_like """/* ${cross44LikeToken} */ SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
        FROM short_key_prefix_long_blocks
        WHERE k LIKE concat(repeat('a',40),'1111%')"""
    checkProfileCounters(cross44LikeToken, ['RowsKeyRangeFiltered'], [])

    String cross44StartsToken = "prefix_cross44_starts_${UUID.randomUUID()}"
    qt_long_blocks_cross44_starts """/* ${cross44StartsToken} */ SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
        FROM short_key_prefix_long_blocks
        WHERE starts_with(k,concat(repeat('a',40),'1111'))"""
    checkProfileCounters(cross44StartsToken, ['RowsKeyRangeFiltered'], [])

    String cross129Token = "prefix_cross129_${UUID.randomUUID()}"
    qt_long_blocks_cross129 """/* ${cross129Token} */ SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
        FROM short_key_prefix_long_blocks
        WHERE starts_with(k,concat(repeat('b',128),'0'))"""
    checkProfileCounters(cross129Token, ['RowsKeyRangeFiltered'], [])

    // CHAR sort keys: zero-padding preserves bytewise order for logical non-NUL strings.
    sql "DROP TABLE IF EXISTS short_key_prefix_char_values"
    sql """CREATE TABLE short_key_prefix_char_values(k CHAR(8) NULL,id INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='1','disable_auto_compaction'='true')"""
    sql """INSERT INTO short_key_prefix_char_values VALUES
        (NULL,0),('',1),('abb',2),('abc',3),('abc ',4),('abc1',5),
        ('abcXtail',6),('abc12345',7),('abd',8),('中文',9),('éclair',10)"""
    sql "sync"
    // A valid prefix wider than CHAR(8) must keep the matcher alongside both bounds.
    explain {
        sql "SELECT id FROM short_key_prefix_char_values WHERE starts_with(k,'abc123456')"
        contains ">= 'abc123456'"
        contains "< 'abc123457'"
        contains "starts_with("
    }
    for (boolean pushdown : [false, true]) {
        sql "SET enable_function_pushdown = ${pushdown}"
        "order_qt_char_like_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_char_values WHERE k LIKE 'abc%'")
        "order_qt_char_suffix_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_char_values WHERE k LIKE 'abc%tail'")
        "order_qt_char_space_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_char_values WHERE k LIKE 'abc %'")
        "order_qt_char_collapse_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_char_values WHERE k <= 'abc' AND k LIKE 'abc%'")
        "order_qt_char_starts_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_char_values WHERE starts_with(k,'abc')")
        "order_qt_char_exact_len_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_char_values WHERE starts_with(k,'abc12345')")
        "order_qt_char_over_len_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_char_values WHERE starts_with(k,'abc123456')")
        "order_qt_char_over_like_${pushdown}"("SELECT id,hex(k) FROM short_key_prefix_char_values WHERE k LIKE 'abc123456%'")
    }
    sql "SET enable_function_pushdown = default"
    order_qt_char_nul "SELECT id,hex(k) FROM short_key_prefix_char_values WHERE starts_with(k,concat('abc',char(0),'1'))"
    order_qt_char_unicode "SELECT id,hex(k) FROM short_key_prefix_char_values WHERE k LIKE '中文%' OR starts_with(k,'é')"

    // CHAR MoW Unique table (PrimaryKeyIndex) + compound key.
    sql "DROP TABLE IF EXISTS short_key_prefix_char_mow"
    sql """CREATE TABLE short_key_prefix_char_mow(tenant INT,k CHAR(16),id INT)
        UNIQUE KEY(tenant,k) DISTRIBUTED BY HASH(tenant) BUCKETS 1
        PROPERTIES('replication_num'='1','enable_unique_key_merge_on_write'='true',
                   'disable_auto_compaction'='true')"""
    sql """INSERT INTO short_key_prefix_char_mow SELECT
        cast(number DIV 2048 + 1 AS INT),
        concat(element_at(['aaa','abc','abd','zzz'],cast((number % 2048) DIV 512 + 1 AS INT)),
               lpad(cast(number AS STRING),6,'0')),
        cast(number AS INT)
        FROM numbers('number'='4096')"""
    sql "sync"

    String charMowTenantToken = "prefix_char_mow_tenant_${UUID.randomUUID()}"
    qt_char_mow_tenant """/* ${charMowTenantToken} */ SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
        FROM short_key_prefix_char_mow WHERE tenant=2"""
    String charMowToken = "prefix_char_mow_${UUID.randomUUID()}"
    qt_char_mow """/* ${charMowToken} */ SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
        FROM short_key_prefix_char_mow WHERE tenant=2 AND k LIKE 'abc%'"""
    String charMowStartsToken = "prefix_char_mow_starts_${UUID.randomUUID()}"
    qt_char_mow_starts """/* ${charMowStartsToken} */ SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
        FROM short_key_prefix_char_mow WHERE tenant=2 AND starts_with(k,'abc')"""
    if (!hasClusterKey("short_key_prefix_char_mow")) {
        def charMowTenantProfile = checkProfileCounters(charMowTenantToken, ['RowsKeyRangeFiltered'], [])
        def charMowProfile = checkProfileCounters(charMowToken, ['RowsKeyRangeFiltered'], [])
        def charMowStartsProfile = checkProfileCounters(charMowStartsToken, ['RowsKeyRangeFiltered'], [])
        assertTrue(counterMax(charMowProfile, 'RowsKeyRangeFiltered') > counterMax(charMowTenantProfile, 'RowsKeyRangeFiltered'))
        assertTrue(counterMax(charMowStartsProfile, 'RowsKeyRangeFiltered') > counterMax(charMowTenantProfile, 'RowsKeyRangeFiltered'))
    }

    // CHAR(64) multi-block seek with a 44-byte prefix crossing block boundaries (full 64-byte
    // CHAR index width).
    sql "DROP TABLE IF EXISTS short_key_prefix_char_blocks"
    sql """CREATE TABLE short_key_prefix_char_blocks(k CHAR(64),id INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='1','disable_auto_compaction'='true')"""
    sql """INSERT INTO short_key_prefix_char_blocks SELECT
        CASE
            WHEN number < 1020 THEN concat(repeat('a',40),'0000',lpad(cast(number AS STRING),6,'0'))
            WHEN number < 2060 THEN concat(repeat('a',40),'1111',lpad(cast(number AS STRING),6,'0'))
            WHEN number < 3072 THEN concat(repeat('a',40),'2222',lpad(cast(number AS STRING),6,'0'))
            ELSE concat(repeat('z',40),'9999',lpad(cast(number AS STRING),6,'0'))
        END,
        cast(number AS INT)
        FROM numbers('number'='4096')"""
    sql "sync"

    String charCross44Token = "prefix_char_cross44_${UUID.randomUUID()}"
    qt_char_blocks_cross44 """/* ${charCross44Token} */ SELECT COUNT(*),SUM(id),MIN(id),MAX(id)
        FROM short_key_prefix_char_blocks WHERE k LIKE concat(repeat('a',40),'1111%')"""
    checkProfileCounters(charCross44Token, ['RowsKeyRangeFiltered'], [])

    // FE replaces exact VARCHAR prefixes with comparisons, allowing LIMIT to cap raw reads.
    // Non-exact, non-leading, CHAR, and MoW predicates keep the original filter.
    sql "SET enable_function_pushdown = true"
    try {
        String eraseLikeToken = "prefix_erase_like_${UUID.randomUUID()}"
        qt_erase_like_count """/* ${eraseLikeToken} */ SELECT COUNT(*)
            FROM short_key_prefix_pages WHERE k LIKE 'abc%'"""
        def eraseLikeProfile = checkProfileCounters(eraseLikeToken, ['RowsKeyRangeFiltered'], [])
        assertFalse(eraseLikeProfile.contains('LikeColumnPredicate'))

        // Eliminating exact LIKE unlocks SegmentIterator::_can_opt_limit_reads() so LIMIT 5
        // caps raw storage reads (ScanRows) directly instead of reading a full batch.
        sql "SET enable_segment_limit_pushdown = true"
        sql "SET enable_parallel_scan = false"
        try {
            String limitLikeToken = "prefix_limit_like_${UUID.randomUUID()}"
            qt_erase_like_limit """/* ${limitLikeToken} */ SELECT COUNT(*) FROM (
                SELECT k,id FROM short_key_prefix_pages WHERE k LIKE 'abc%' LIMIT 5) t"""
            def limitLikeProfile = checkProfileCounters(limitLikeToken, ['RowsKeyRangeFiltered'], [])
            assertFalse(limitLikeProfile.contains('LikeColumnPredicate'))
            assertTrue(counterMax(limitLikeProfile, 'ScanRows') == 5,
                "Expected ScanRows == 5 for eliminated LIKE + LIMIT 5, got ${counterMax(limitLikeProfile, 'ScanRows')}")
            assertTrue(counterMax(limitLikeProfile, 'RowsRead') == 5,
                "Expected RowsRead == 5 for eliminated LIKE + LIMIT 5, got ${counterMax(limitLikeProfile, 'RowsRead')}")
        } finally {
            sql "SET enable_segment_limit_pushdown = default"
            sql "SET enable_parallel_scan = default"
        }

        String keepSuffixToken = "prefix_keep_suffix_${UUID.randomUUID()}"
        qt_keep_suffix_count """/* ${keepSuffixToken} */ SELECT COUNT(*)
            FROM short_key_prefix_pages WHERE k LIKE 'abc%tail'"""
        def keepSuffixProfile = checkProfileCounters(keepSuffixToken, ['RowsKeyRangeFiltered'], [])
        assertTrue(keepSuffixProfile.contains('LikeColumnPredicate'))

        qt_coexist_like_and_suffix """SELECT COUNT(*) FROM short_key_prefix_pages
            WHERE k LIKE 'abc%' AND k LIKE '%tail'"""

        // Ordinary comparison bounds intersect the fixed IN set before BE constructs scan keys.
        // Only abc1 survives and there is no residual LIKE.
        String mixedInToken = "prefix_mixed_in_${UUID.randomUUID()}"
        order_qt_mixed_in_pushdown_true """/* ${mixedInToken} */ SELECT id,hex(k)
            FROM short_key_prefix_values WHERE k IN ('abc1','abd') AND k LIKE 'abc%'"""
        def mixedInProfile = checkProfileCounters(mixedInToken, ['RowsKeyRangeFiltered'], [])
        assertFalse(mixedInProfile.contains('LikeColumnPredicate'))

        // The second key can be used with tenant=2. A missing tenant or a range keeps LIKE.
        String compoundExactToken = "prefix_compound_exact_${UUID.randomUUID()}"
        qt_compound_exact_erase """/* ${compoundExactToken} */ SELECT COUNT(*)
            FROM short_key_prefix_compound WHERE tenant=2 AND k LIKE 'abc%'"""
        def compoundExactProfile = checkProfileCounters(compoundExactToken, ['RowsKeyRangeFiltered'], [])
        assertFalse(compoundExactProfile.contains('LikeColumnPredicate'))

        String nonLeadingToken = "prefix_non_leading_${UUID.randomUUID()}"
        qt_non_leading_redispatch """/* ${nonLeadingToken} */ SELECT COUNT(*)
            FROM short_key_prefix_compound WHERE k LIKE 'abc%'"""
        def nonLeadingProfile = checkProfileCounters(nonLeadingToken, [], ['RowsKeyRangeFiltered'])
        assertTrue(nonLeadingProfile.contains('LikeColumnPredicate'))

        String rangeBlockedToken = "prefix_range_blocked_${UUID.randomUUID()}"
        qt_range_blocked_redispatch """/* ${rangeBlockedToken} */ SELECT COUNT(*)
            FROM short_key_prefix_compound WHERE tenant > 2 AND k LIKE 'abc%'"""
        def rangeBlockedProfile = checkProfileCounters(rangeBlockedToken, ['RowsKeyRangeFiltered'], [])
        assertTrue(rangeBlockedProfile.contains('LikeColumnPredicate'))

        // CHAR sort key keeps LikeColumnPredicate even for pure trailing '%'.
        String charKeepToken = "prefix_char_keep_${UUID.randomUUID()}"
        qt_char_keep_like """/* ${charKeepToken} */ SELECT COUNT(*)
            FROM short_key_prefix_char_blocks WHERE k LIKE concat(repeat('a',40),'1111%')"""
        def charKeepProfile = checkProfileCounters(charKeepToken, ['RowsKeyRangeFiltered'], [])
        assertTrue(charKeepProfile.contains('LikeColumnPredicate'))
    } finally {
        sql "SET enable_function_pushdown = false"
    }
    order_qt_mixed_in_pushdown_false """SELECT id,hex(k) FROM short_key_prefix_values
        WHERE k IN ('abc1','abd') AND k LIKE 'abc%'"""

    String eraseStartsToken = "prefix_erase_starts_${UUID.randomUUID()}"
    qt_erase_starts_count """/* ${eraseStartsToken} */ SELECT COUNT(*)
        FROM short_key_prefix_pages WHERE starts_with(k,'abc')"""
    checkProfileCounters(eraseStartsToken, ['RowsKeyRangeFiltered'], [])

    sql "SET enable_segment_limit_pushdown = true"
    sql "SET enable_parallel_scan = false"
    try {
        String limitStartsToken = "prefix_limit_starts_${UUID.randomUUID()}"
        qt_erase_starts_limit """/* ${limitStartsToken} */ SELECT COUNT(*) FROM (
            SELECT k,id FROM short_key_prefix_pages WHERE starts_with(k,'abc') LIMIT 5) t"""
        def limitStartsProfile = checkProfileCounters(limitStartsToken, ['RowsKeyRangeFiltered'], [])
        assertTrue(counterMax(limitStartsProfile, 'ScanRows') == 5,
            "Expected ScanRows == 5 for eliminated starts_with + LIMIT 5, got ${counterMax(limitStartsProfile, 'ScanRows')}")
        assertTrue(counterMax(limitStartsProfile, 'RowsRead') == 5,
            "Expected RowsRead == 5 for eliminated starts_with + LIMIT 5, got ${counterMax(limitStartsProfile, 'RowsRead')}")
    } finally {
        sql "SET enable_segment_limit_pushdown = default"
        sql "SET enable_parallel_scan = default"
    }

    // Invalid UTF-8 fallback: raw 0xFF prevents folding to a string literal, so the
    // exact-width and over-width predicates are evaluated without inferred bounds.
    sql "DROP TABLE IF EXISTS short_key_prefix_char4_carry"
    sql """CREATE TABLE short_key_prefix_char4_carry(k CHAR(4),id INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='1','disable_auto_compaction'='true')"""
    sql "INSERT INTO short_key_prefix_char4_carry VALUES ('abc',1),('abcd',2),('abce',3)"
    sql "sync"
    order_qt_char4_over_carry_starts """SELECT id,hex(k) FROM short_key_prefix_char4_carry
        WHERE starts_with(k,concat('abcd',unhex('ff')))"""
    order_qt_char4_exact_carry_starts """SELECT id,hex(k) FROM short_key_prefix_char4_carry
        WHERE starts_with(k,concat('abc',unhex('ff')))"""

    // Multi-column MoW PK marker guard (0x02): ('a', 1) encodes as `02 'a' 02 <1>`, which falls
    // inside [02 'a' 02 00, 02 'a' 03 00); keeping starts_with prevents false-positive ('a', 1).
    sql "DROP TABLE IF EXISTS short_key_prefix_mow_marker"
    sql """CREATE TABLE short_key_prefix_mow_marker(k1 VARCHAR(16),k2 INT,id INT)
        UNIQUE KEY(k1,k2) DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES('replication_num'='1','enable_unique_key_merge_on_write'='true',
                   'disable_auto_compaction'='true')"""
    sql "INSERT INTO short_key_prefix_mow_marker VALUES ('a',1,10),('b',1,30)"
    sql "INSERT INTO short_key_prefix_mow_marker VALUES (concat('a',char(2),'x'),1,20)"
    sql "sync"
    order_qt_mow_marker_guard """SELECT id,hex(k1),k2 FROM short_key_prefix_mow_marker
        WHERE starts_with(k1,concat('a',char(2)))"""
    order_qt_mow_normal_prefix """SELECT id,hex(k1),k2 FROM short_key_prefix_mow_marker
        WHERE starts_with(k1,'a')"""
    sql "SET enable_function_pushdown = true"
    try {
        String mowKeepToken = "prefix_mow_keep_${UUID.randomUUID()}"
        order_qt_mow_keep_like """/* ${mowKeepToken} */ SELECT id,hex(k1),k2
            FROM short_key_prefix_mow_marker WHERE k1 LIKE 'a%'"""
        def requiredCounters = hasClusterKey("short_key_prefix_mow_marker") ? [] : ['RowsKeyRangeFiltered']
        def mowKeepProfile = checkProfileCounters(mowKeepToken, requiredCounters, [])
        assertTrue(mowKeepProfile.contains('LikeColumnPredicate'))
    } finally {
        sql "SET enable_function_pushdown = false"
    }

    // Compound key with leading CHAR containing embedded NUL bytes: CHAR decoding truncates at
    // the first NUL so ('a\0a','zzz') and ('a\0b','abc1') collapse to decoded c='a' out of k
    // order inside the block. Prefix pruning must not extend scan keys past a leading CHAR key.
    sql "DROP TABLE IF EXISTS short_key_prefix_char_compound_nul"
    sql """CREATE TABLE short_key_prefix_char_compound_nul(c CHAR(4),k VARCHAR(8),id INT)
        DUPLICATE KEY(c,k) DISTRIBUTED BY HASH(c) BUCKETS 1
        PROPERTIES('replication_num'='1','short_key'='1','disable_auto_compaction'='true')"""
    sql """INSERT INTO short_key_prefix_char_compound_nul VALUES
        ('0','x',1),(unhex('610061'),'zzz',2),(unhex('610062'),'abc1',3)"""
    sql "sync"
    try {
        for (boolean enabled : [true, false]) {
            sql "SET enable_short_key_string_prefix_pruning = ${enabled}"
            "order_qt_char_compound_nul_starts_${enabled}"(
                "SELECT id,hex(c),k FROM short_key_prefix_char_compound_nul WHERE c='a' AND starts_with(k,'abc')")
            "order_qt_char_compound_nul_like_${enabled}"(
                "SELECT id,hex(c),k FROM short_key_prefix_char_compound_nul WHERE c='a' AND k LIKE 'abc%'")
        }
    } finally {
        sql "SET enable_short_key_string_prefix_pruning = true"
    }

    // Session variable switch: disabling enable_short_key_string_prefix_pruning disables both
    // short-key prefix pruning and exact predicate elimination.
    sql "SET enable_function_pushdown = true"
    sql "SET enable_short_key_string_prefix_pruning = false"
    try {
        explain {
            sql "SELECT k FROM short_key_prefix_values WHERE k LIKE 'abc%'"
            contains "like 'abc%'"
            notContains ">= 'abc'"
        }
        String disabledLikeToken = "prefix_disabled_like_${UUID.randomUUID()}"
        qt_disabled_like_count """/* ${disabledLikeToken} */ SELECT COUNT(*)
            FROM short_key_prefix_pages WHERE k LIKE 'abc%'"""
        def disabledLikeProfile = checkProfileCounters(disabledLikeToken, [], ['RowsKeyRangeFiltered'])
        assertTrue(disabledLikeProfile.contains('LikeColumnPredicate'))

        String disabledStartsToken = "prefix_disabled_starts_${UUID.randomUUID()}"
        qt_disabled_starts_count """/* ${disabledStartsToken} */ SELECT COUNT(*)
            FROM short_key_prefix_pages WHERE starts_with(k, 'abc')"""
        checkProfileCounters(disabledStartsToken, [], ['RowsKeyRangeFiltered'])
    } finally {
        sql "SET enable_short_key_string_prefix_pruning = true"
        sql "SET enable_function_pushdown = false"
    }
}
