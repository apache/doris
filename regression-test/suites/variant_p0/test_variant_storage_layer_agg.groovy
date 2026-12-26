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

suite("test_variant_storage_layer_agg", "p0") {
    // 1. Hierarchical VARIANT NOT NULL:
    //    - COUNT(v['b']) must not push COUNT (subcolumn slot is nullable).
    //    - MIN(k), COUNT(v['b']) must not push MIX onto VStatisticsIterator.
    sql "DROP TABLE IF EXISTS test_variant_agg_typed_nn"
    sql """
        CREATE TABLE test_variant_agg_typed_nn (
            k INT NOT NULL,
            v VARIANT<'b': INT, PROPERTIES(
                "variant_enable_doc_mode" = "false",
                "variant_doc_materialization_min_rows" = "0",
                "variant_max_subcolumns_count" = "2"
            )> NOT NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_variant_agg_typed_nn VALUES
            (1, parse_to_variant('{"b": "not_an_int"}')),
            (2, parse_to_variant('{"b": {"c": 456}}'))
    """
    qt_typed_count_subcol "SELECT COUNT(v['b']) FROM test_variant_agg_typed_nn"
    qt_typed_count_star_and_root "SELECT COUNT(*), COUNT(v) FROM test_variant_agg_typed_nn"
    qt_typed_mix_min_subcol "SELECT MIN(k), COUNT(v['b']) FROM test_variant_agg_typed_nn"
    qt_typed_mix_max_subcol "SELECT MAX(k), COUNT(v['b']) FROM test_variant_agg_typed_nn"

    // 2. Pure-leaf VARIANT NOT NULL with missing subcolumn on some rows:
    //    - COUNT(v['b']) must count only rows where v['b'] is non-NULL (2), not 0 or 3.
    //    - MIN(k), COUNT(v['b']) must not push MIX onto VStatisticsIterator (would crash BE).
    //    - MIN(k), COUNT(v) must also return exact results.
    sql "DROP TABLE IF EXISTS test_variant_agg_leaf_nn"
    sql """
        CREATE TABLE test_variant_agg_leaf_nn (
            k INT NOT NULL,
            v VARIANT<PROPERTIES(
                "variant_enable_doc_mode" = "false",
                "variant_doc_materialization_min_rows" = "0",
                "variant_max_subcolumns_count" = "2"
            )> NOT NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_variant_agg_leaf_nn VALUES
            (1, parse_to_variant('{"b": 10}')),
            (2, parse_to_variant('{"b": 20}')),
            (3, parse_to_variant('{"c": 30}'))
    """
    qt_leaf_count_subcol "SELECT COUNT(v['b']) FROM test_variant_agg_leaf_nn"
    qt_leaf_count_star_and_root "SELECT COUNT(*), COUNT(v) FROM test_variant_agg_leaf_nn"
    qt_leaf_mix_min_subcol "SELECT MIN(k), COUNT(v['b']) FROM test_variant_agg_leaf_nn"
    qt_leaf_mix_max_subcol "SELECT MAX(k), COUNT(v['b']) FROM test_variant_agg_leaf_nn"
    qt_leaf_mix_min_root "SELECT MIN(k), COUNT(v) FROM test_variant_agg_leaf_nn"

    // 3. Pure-leaf VARIANT NOT NULL where every row has scalar v['b']:
    sql "DROP TABLE IF EXISTS test_variant_agg_leaf_all_nn"
    sql """
        CREATE TABLE test_variant_agg_leaf_all_nn (
            k INT NOT NULL,
            v VARIANT<PROPERTIES(
                "variant_enable_doc_mode" = "false",
                "variant_doc_materialization_min_rows" = "0",
                "variant_max_subcolumns_count" = "2"
            )> NOT NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_variant_agg_leaf_all_nn VALUES
            (1, parse_to_variant('{"b": 10}')),
            (2, parse_to_variant('{"b": 20}'))
    """
    qt_leaf_all_count_subcol "SELECT COUNT(v['b']) FROM test_variant_agg_leaf_all_nn"
    qt_leaf_all_mix_min_subcol "SELECT MIN(k), COUNT(v['b']) FROM test_variant_agg_leaf_all_nn"
}
