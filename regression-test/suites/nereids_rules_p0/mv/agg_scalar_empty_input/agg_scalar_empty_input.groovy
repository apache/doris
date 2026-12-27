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

suite("agg_scalar_empty_input") {
    String db = context.config.getDbNameByFile(context.file)
    sql "use ${db}"
    sql "set pre_materialized_view_rewrite_strategy = TRY_IN_RBO"
    sql "set runtime_filter_mode=OFF"
    sql "SET ignore_shape_nodes='PhysicalDistribute'"
    // The same query text runs once with the rewrite off and once with it on, so the cached result of the
    // first run would be replayed for the second one instead of the rewritten plan being executed.
    sql "SET enable_sql_cache=false"

    sql """DROP MATERIALIZED VIEW IF EXISTS scalar_agg_empty_mv"""
    sql """DROP MATERIALIZED VIEW IF EXISTS scalar_agg_uniform_mv"""
    sql """DROP TABLE IF EXISTS scalar_agg_empty_base"""

    sql """
    CREATE TABLE scalar_agg_empty_base (k INT NOT NULL, v INT NOT NULL)
    DUPLICATE KEY(k)
    DISTRIBUTED BY HASH(k) BUCKETS 1
    PROPERTIES ("replication_num" = "1")
    """

    // 2000 rows over 100 distinct k values, so the pre-aggregated mv is much cheaper to read than
    // the base table and the rewritten plan is the one the optimizer picks. k = 9999 matches nothing,
    // and k = 1 holds v = 1, 101, ... 1901.
    sql """INSERT INTO scalar_agg_empty_base SELECT number % 100, number FROM numbers("number" = "2000")"""
    // Supply the base row count and the statistics for filters on k and v before the first tablet report.
    sql """ALTER TABLE scalar_agg_empty_base MODIFY COLUMN k SET STATS
           ('row_count'='2000', 'ndv'='100', 'num_nulls'='0',
            'min_value'='0', 'max_value'='99', 'data_size'='8000')"""
    sql """ALTER TABLE scalar_agg_empty_base MODIFY COLUMN v SET STATS
           ('row_count'='2000', 'ndv'='2000', 'num_nulls'='0',
            'min_value'='0', 'max_value'='1999', 'data_size'='8000')"""

    def mvSql = """select k, count(*) as cnt, sum(v) as s, min(v) as mn, max(v) as mx """ +
            """from scalar_agg_empty_base group by k"""

    def qCountEmpty = """select count(*) from scalar_agg_empty_base where k = 9999"""
    def qCountMatched = """select count(*) from scalar_agg_empty_base where k = 1"""
    def qCountAll = """select count(*) from scalar_agg_empty_base"""
    def qCountProjected = """select count(*) + 1 from scalar_agg_empty_base where k = 9999"""
    def qCountDistinct = """select count(distinct v) from scalar_agg_empty_base where k = 9999"""
    def qSumEmpty = """select sum(v) from scalar_agg_empty_base where k = 9999"""
    def qSumMatched = """select sum(v) from scalar_agg_empty_base where k = 1"""
    def qSumAll = """select sum(v) from scalar_agg_empty_base"""
    def qMinEmpty = """select min(v) from scalar_agg_empty_base where k = 9999"""
    def qMinMatched = """select min(v) from scalar_agg_empty_base where k = 1"""
    def qMaxEmpty = """select max(v) from scalar_agg_empty_base where k = 9999"""
    def qMaxMatched = """select max(v) from scalar_agg_empty_base where k = 1"""

    // Reference results, computed on the base table: a scalar aggregate always emits exactly one
    // row, COUNT of an empty input is 0 while SUM/MIN/MAX of an empty input are NULL.
    sql "set enable_materialized_view_rewrite=false"
    order_qt_count_off_empty "${qCountEmpty}"
    order_qt_count_off_matched "${qCountMatched}"
    order_qt_count_off_all "${qCountAll}"
    order_qt_count_off_projected "${qCountProjected}"
    order_qt_count_off_distinct "${qCountDistinct}"
    order_qt_sum_off_empty "${qSumEmpty}"
    order_qt_sum_off_matched "${qSumMatched}"
    order_qt_sum_off_all "${qSumAll}"
    order_qt_min_off_empty "${qMinEmpty}"
    order_qt_min_off_matched "${qMinMatched}"
    order_qt_max_off_empty "${qMaxEmpty}"
    order_qt_max_off_matched "${qMaxMatched}"

    // The mv groups by k while these queries are scalar, so the mv dimensions may only be dropped
    // if the aggregate node is kept: rolling COUNT up must yield 0 and SUM/MIN/MAX must yield NULL.
    sql "set enable_materialized_view_rewrite=true"
    async_mv_rewrite_success(db, mvSql, qCountEmpty, "scalar_agg_empty_mv")
    sql """ANALYZE TABLE scalar_agg_empty_mv WITH SYNC"""
    mv_rewrite_success(qCountMatched, "scalar_agg_empty_mv")
    mv_rewrite_success(qCountProjected, "scalar_agg_empty_mv")
    mv_rewrite_success(qSumEmpty, "scalar_agg_empty_mv")
    mv_rewrite_success(qSumMatched, "scalar_agg_empty_mv")
    mv_rewrite_success(qSumAll, "scalar_agg_empty_mv")
    mv_rewrite_success(qMinEmpty, "scalar_agg_empty_mv")
    mv_rewrite_success(qMinMatched, "scalar_agg_empty_mv")
    mv_rewrite_success(qMaxEmpty, "scalar_agg_empty_mv")
    mv_rewrite_success(qMaxMatched, "scalar_agg_empty_mv")
    // count(distinct v) is stored in the mv as an already computed value and can not be rolled up,
    // so the mv must not answer this query at all.
    mv_rewrite_fail(qCountDistinct, "scalar_agg_empty_mv")
    // count(*) without a predicate is answered straight from the FE table metadata by
    // REWRITE_SIMPLE_AGG_TO_CONSTANT, so the mv is not expected to be used for it.

    // The scalar aggregate must survive the rewrite: an mv scan alone would return no row at all.
    order_qt_count_on_empty "${qCountEmpty}"
    order_qt_count_on_matched "${qCountMatched}"
    order_qt_count_on_all "${qCountAll}"
    order_qt_count_on_projected "${qCountProjected}"
    order_qt_count_on_distinct "${qCountDistinct}"
    order_qt_sum_on_empty "${qSumEmpty}"
    order_qt_sum_on_matched "${qSumMatched}"
    order_qt_sum_on_all "${qSumAll}"
    order_qt_min_on_empty "${qMinEmpty}"
    order_qt_min_on_matched "${qMinMatched}"
    order_qt_max_on_empty "${qMaxEmpty}"
    order_qt_max_on_matched "${qMaxMatched}"
    // Whether the scalar aggregate is split into a local and a global aggregate is a cost based
    // choice which depends on the number of backends, so pin the one phase aggregation here to keep
    // the shape assertion about the aggregate itself independent of the cluster it runs on.
    sql "set agg_phase=1"
    qt_shape_count_on """explain shape plan ${qCountEmpty}"""
    qt_shape_min_on """explain shape plan ${qMinEmpty}"""

    // A having clause filters the rows the top aggregate produces. Keeping the aggregate is what makes the
    // roll up possible, and the filter then stays above it and is evaluated on the rolled up value, so the
    // mv is still used and a having which the single rolled up row does not pass yields no row at all.
    def qHavingPasses = """select count(*) from scalar_agg_empty_base where k = 1 having count(*) > 0"""
    def qHavingRejects = """select count(*) from scalar_agg_empty_base where k = 1 having count(*) > 100000"""
    def qHavingEmptyInput = """select count(*) from scalar_agg_empty_base where k = 9999 having count(*) > 0"""
    sql "set enable_materialized_view_rewrite=false"
    order_qt_having_off_passes "${qHavingPasses}"
    order_qt_having_off_rejects "${qHavingRejects}"
    order_qt_having_off_empty "${qHavingEmptyInput}"
    sql "set enable_materialized_view_rewrite=true"
    mv_rewrite_success(qHavingPasses, "scalar_agg_empty_mv")
    mv_rewrite_success(qHavingRejects, "scalar_agg_empty_mv")
    mv_rewrite_success(qHavingEmptyInput, "scalar_agg_empty_mv")
    order_qt_having_on_passes "${qHavingPasses}"
    order_qt_having_on_rejects "${qHavingRejects}"
    order_qt_having_on_empty "${qHavingEmptyInput}"
    qt_shape_having """explain shape plan ${qHavingRejects}"""

    // An mv with a having clause of its own stores only the groups which passed that clause, so the clause
    // is a condition on the value the mv aggregated. A scalar query which repeats the very same condition
    // does not ask for the same value: its aggregate is computed over the mv rows its own filter selects,
    // and over nothing at all an aggregate rolls up to 0 while the query computed on the base table yields
    // no row. The mv can not answer such a query, so it must not be used for it.
    def havingMvSql = """select k, count(*) as cnt from scalar_agg_empty_base group by k having count(*) > 0"""
    def qHavingMvMatched = """select count(*) from scalar_agg_empty_base where k = 1 having count(*) > 0"""
    def qHavingMvEmpty = """select count(*) from scalar_agg_empty_base where k = 9999 having count(*) > 0"""
    async_mv_rewrite_fail(db, havingMvSql, qHavingMvEmpty, "scalar_agg_having_mv")
    sql """ANALYZE TABLE scalar_agg_having_mv WITH SYNC"""
    mv_rewrite_fail(qHavingMvMatched, "scalar_agg_having_mv")
    sql "set enable_materialized_view_rewrite=false"
    order_qt_having_mv_off_matched "${qHavingMvMatched}"
    order_qt_having_mv_off_empty "${qHavingMvEmpty}"
    sql "set enable_materialized_view_rewrite=true"
    order_qt_having_mv_on_matched "${qHavingMvMatched}"
    order_qt_having_mv_on_empty "${qHavingMvEmpty}"

    // A query which keeps one of the mv dimensions may still drop the aggregate node: the equality
    // filter makes the remaining mv dimension uniform, so the mv holds exactly one row per group.
    def uniformMvSql = """select k, v, count(*) as cnt from scalar_agg_empty_base group by k, v"""
    def qUniform = """select k, count(*) from scalar_agg_empty_base where v = 1001 group by k"""
    def qUniformEmpty = """select k, count(*) from scalar_agg_empty_base where v = 999999 group by k"""
    sql """DROP MATERIALIZED VIEW IF EXISTS scalar_agg_empty_mv"""
    async_mv_rewrite_success(db, uniformMvSql, qUniform, "scalar_agg_uniform_mv")
    sql """ANALYZE TABLE scalar_agg_uniform_mv WITH SYNC"""
    mv_rewrite_success(qUniformEmpty, "scalar_agg_uniform_mv")

    sql "set enable_materialized_view_rewrite=false"
    order_qt_uniform_off "${qUniform}"
    order_qt_uniform_off_empty "${qUniformEmpty}"
    sql "set enable_materialized_view_rewrite=true"
    order_qt_uniform_on "${qUniform}"
    order_qt_uniform_on_empty "${qUniformEmpty}"
    qt_shape_uniform """explain shape plan ${qUniform}"""
}
