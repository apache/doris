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

suite("test_scanner_lazy_expr_init") {
    sql "DROP TABLE IF EXISTS scanner_lazy_expr_init"
    sql """
        CREATE TABLE scanner_lazy_expr_init (
            id INT NOT NULL,
            label VARCHAR(16)
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 16
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO scanner_lazy_expr_init
        SELECT number, CASE number % 4
                           WHEN 0 THEN 'group-0'
                           WHEN 1 THEN 'group-1'
                           WHEN 2 THEN 'other'
                           ELSE NULL END
        FROM numbers("number" = "16384")
    """

    // The same result for every qualifying row makes an unordered LIMIT deterministic.
    qt_limit """
        SELECT IF(label RLIKE '^group-[0-9]+', upper(label), 'other')
        FROM scanner_lazy_expr_init WHERE id % 4 = 1 LIMIT 1
    """
    qt_filtered """
        SELECT label RLIKE '^group-[0-9]+'
        FROM scanner_lazy_expr_init WHERE id % 4 = 1 AND label = 'other'
    """
    qt_all """
        SELECT CASE WHEN label RLIKE '^group-[0-9]+' THEN upper(label)
                    WHEN label IS NULL THEN 'missing'
                    ELSE label END AS category,
               COUNT(*), SUM(id)
        FROM scanner_lazy_expr_init
        WHERE id % 8 IN (0, 1, 2, 3, 5)
        GROUP BY category ORDER BY category
    """

    // A predicate on a SUM column must run on the merged value. Neither input
    // for id 1 passes on its own, while the first input for id 2 would pass.
    sql "DROP TABLE IF EXISTS scanner_lazy_expr_agg"
    sql """
        CREATE TABLE scanner_lazy_expr_agg (
            id INT NOT NULL,
            amount BIGINT SUM NOT NULL
        )
        AGGREGATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO scanner_lazy_expr_agg VALUES (1, 1), (2, 3)"
    sql "INSERT INTO scanner_lazy_expr_agg VALUES (1, 2), (2, 2)"
    qt_residual """
        SELECT id, amount * 10 FROM scanner_lazy_expr_agg
        WHERE amount % 3 = 0 LIMIT 1
    """
}
