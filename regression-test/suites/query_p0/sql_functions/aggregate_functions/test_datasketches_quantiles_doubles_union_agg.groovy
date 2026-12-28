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

suite("test_datasketches_quantiles_doubles_union_agg") {
    // Classic Quantiles SerVer 3. Each word below is a little-endian double.
    def zero = "0000000000000000"
    def one = "000000000000F03F"
    def two = "0000000000000040"
    def three = "0000000000000840"
    def four = "0000000000001040"
    def ten = "0000000000002440"
    def thousand = "0000000000408F40"
    def nan = "000000000000F87F"
    def negInf = "000000000000F0FF"
    def posInf = "000000000000F07F"
    def header = "0203081A80000000"
    def n4 = "0400000000000000"
    def exact = header + n4 + one + four + one + two + three + four
    def empty = "0103081C02000000"
    def infinities = header + n4 + negInf + posInf + negInf + "000000000000F0BF" + zero + posInf
    def zeros = header + n4 + zero * 6
    def slow = header + "0100000000000000" + thousand * 3
    def fast = header + "6300000000000000" + ten * 101

    sql "DROP TABLE IF EXISTS quantiles_doubles_input"
    sql """
        CREATE TABLE quantiles_doubles_input (id INT, grp INT, sk STRING, fixed_sk CHAR(4))
        DISTRIBUTED BY HASH(id) BUCKETS 3 PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO quantiles_doubles_input (id, grp, sk) VALUES
            (1, 1, NULL), (2, 1, unhex('${empty}')), (3, 1, unhex('${exact}')),
            (4, 2, unhex('${fast}')), (5, 2, unhex('${slow}')),
            (6, 3, NULL), (7, 4, unhex('${zeros}')), (8, 5, unhex('${infinities}'))
    """
    order_qt_grouped """
        SELECT grp, datasketches_quantiles_doubles_union_agg(sk, 0.5),
               ds_quantiles_doubles_estimate(sk, 0.5, 'inClusive'),
               datasketches_quantiles_doubles_estimate(sk, 0.5, 'exclusive'),
               ds_quantiles_doubles_estimate(sk, 0.95),
               ds_quantiles_doubles_estimate(sk, 0), ds_quantiles_doubles_estimate(sk, 1, 'EXCLUSIVE')
        FROM quantiles_doubles_input GROUP BY grp
    """
    order_qt_exchange """
        SELECT /*+ SET_VAR(agg_phase=2) */ grp,
               ds_quantiles_doubles_estimate(sk, 0.5, 'EXCLUSIVE'),
               ds_quantiles_doubles_estimate(sk, 0.95)
        FROM quantiles_doubles_input GROUP BY grp
    """
    // Split [1, 2] and [3, 4] across separate partitions so phase-1 produces two nonempty partials
    // for grp=1; dropping either partial changes the median and an endpoint.
    def lowHalf = header + "0200000000000000" + one + two + one + two
    def highHalf = header + "0200000000000000" + three + four + three + four
    sql "DROP TABLE IF EXISTS quantiles_doubles_exchange"
    sql """
        CREATE TABLE quantiles_doubles_exchange (part INT, grp INT, sk STRING)
        PARTITION BY LIST(part) (
            PARTITION p1 VALUES IN ("1"),
            PARTITION p2 VALUES IN ("2")
        )
        DISTRIBUTED BY HASH(part) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO quantiles_doubles_exchange VALUES
            (1, 1, unhex('${lowHalf}')), (2, 1, unhex('${highHalf}')),
            (1, 2, NULL), (2, 2, unhex('${exact}'))
    """
    // Split [1, 2] and [3, 4] across separate partitions and UNION ALL branches so phase-1 emits
    // two nonempty partials for grp=1 across VEXCHANGE rather than pre-shuffling by grp before
    // local aggregation; dropping either partial changes both medians and an endpoint.
    order_qt_exchange_merge """
        SELECT /*+ SET_VAR(agg_phase=2) */
               grp,
               ds_quantiles_doubles_estimate(sk, 0.5),
               ds_quantiles_doubles_estimate(sk, 0.5, 'EXCLUSIVE'),
               ds_quantiles_doubles_estimate(sk, 0),
               ds_quantiles_doubles_estimate(sk, 1)
        FROM (
            SELECT grp, sk FROM quantiles_doubles_exchange WHERE part = 1
            UNION ALL
            SELECT grp, sk FROM quantiles_doubles_exchange WHERE part = 2
        ) t GROUP BY grp
    """
    qt_no_rows "SELECT ds_quantiles_doubles_estimate(sk, 0.5) FROM quantiles_doubles_input WHERE id < 0"
    qt_null "SELECT ds_quantiles_doubles_estimate(NULL, 0.5)"
    qt_empty "SELECT ds_quantiles_doubles_estimate(unhex('${empty}'), 0.5)"
    qt_varbinary """
        SELECT ds_quantiles_doubles_estimate(from_base64_binary(to_base64(unhex('${exact}'))), 0.5)
    """
    qt_varchar "SELECT ds_quantiles_doubles_estimate(CAST(unhex('${exact}') AS VARCHAR(128)), 0.5)"
    qt_repeated """
        SELECT ds_quantiles_doubles_estimate(sk, 0.5) FROM (
            SELECT unhex('${slow}') sk UNION ALL SELECT unhex('${slow}') UNION ALL
            SELECT unhex('${header}0100000000000000${one * 3}')
        ) t
    """
    sql "set debug_skip_fold_constant = true"
    qt_fold """
        SELECT ds_quantiles_doubles_estimate(sk, CAST(0.25 AS FLOAT) + 0.25, concat('EX', 'clusive'))
        FROM quantiles_doubles_input WHERE grp = 1
    """
    sql "set debug_skip_fold_constant = false"

    // Java DataSketches 4.2.0, k=128. First 256 updates are 10, next 256 are 1000.
    // toByteArray(true) and toByteArray(false) have the same length at n=64.
    def body64 = "4000000000000000" + ten * 66
    def metadata512 = "0002000000000000" + ten + thousand
    def compact512 = header + metadata512 + ten * 64 + thousand * 64
    def updatable = "0203080080000000"
    qt_java """
        SELECT ds_quantiles_doubles_estimate(unhex('${header + body64}'), 0.95),
               ds_quantiles_doubles_estimate(unhex('${compact512}'), 0.95)
    """
    sql "DROP TABLE IF EXISTS quantiles_doubles_empty"
    sql """
        CREATE TABLE quantiles_doubles_empty (id INT, sk STRING NOT NULL)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO quantiles_doubles_empty VALUES (1, unhex('${empty}')),
            (2, unhex('0103081E80000000')), (3, unhex('0103080480000000'))
    """
    qt_empty_not_null "SELECT ds_quantiles_doubles_estimate(sk, 0.5) FROM quantiles_doubles_empty"
    qt_java_empty_mixed """
        SELECT ds_quantiles_doubles_estimate(sk, 0.5) FROM (
            SELECT sk FROM quantiles_doubles_empty UNION ALL SELECT unhex('${exact}')
        ) t
    """
    // At k=2 the two retained items have weight 2. The recorded minimum was not retained.
    def compressed = "0203081802000000" + n4 + one + four + two + four
    qt_mixed_k """
        SELECT ds_quantiles_doubles_estimate(sk, 0, 'EXCLUSIVE'),
               ds_quantiles_doubles_estimate(sk, 1)
        FROM (SELECT unhex('${compressed}') sk UNION ALL SELECT unhex('${compact512}')) t
    """

    // Two retained 10s of weight 4 outweigh three exact 1000s of weight 1.
    // Ignoring weights would give a median of 1000. The three exact items fit below 2*k.
    def eightTens = "02030818020000000800000000000000" + ten * 4
    def threeThousands = header + "0300000000000000" + thousand * 5
    qt_weighted_mixed_k """
        SELECT /*+ SET_VAR(agg_phase=2) */ ds_quantiles_doubles_estimate(sk, 0.5),
               ds_quantiles_doubles_estimate(sk, 0.75),
               ds_quantiles_doubles_estimate(sk, 0.5, 'EXCLUSIVE')
        FROM (SELECT unhex('${eightTens}') sk UNION ALL SELECT unhex('${threeThousands}')) t
    """

    def expectFailure = { statement, reason ->
        test {
            sql statement
            exception reason
        }
    }
    sql "set enable_fold_constant_by_be = true"
    qt_fold_be """
        SELECT ds_quantiles_doubles_estimate(sk, 0.5 + CAST(crc32('') AS DOUBLE)),
               ds_quantiles_doubles_estimate(sk, 0.5 + CAST(crc32('') AS DOUBLE),
                   if(crc32('') = 0, 'exclusive', 'inclusive'))
        FROM quantiles_doubles_input WHERE grp = 1
    """
    expectFailure("""SELECT ds_quantiles_doubles_estimate(sk, 2.0 + CAST(crc32('') AS DOUBLE))
        FROM quantiles_doubles_input WHERE grp = 1""", "requires rank")
    expectFailure("""SELECT ds_quantiles_doubles_estimate(sk, 0.5, if(crc32('') = 0, 'invalid', 'inclusive'))
        FROM quantiles_doubles_input WHERE grp = 1""", "requires search_criteria")
    sql "set enable_fold_constant_by_be = false"
    expectFailure("""SELECT ds_quantiles_doubles_estimate(sk, 0.5 + CAST(crc32('') AS DOUBLE))
        FROM quantiles_doubles_input WHERE grp = 1""", "requires rank")
    [updatable + body64, updatable + metadata512 + zero * 256 + ten * 192 + thousand * 64].each { value ->
        expectFailure("SELECT ds_quantiles_doubles_estimate(unhex('${value}'), 0.5)", "requires a Compact sketch")
    }
    // Exact sketches retain every sample. A fabricated minimum must fail even at rank zero.
    def wrongMin = header + n4 + zero + four + one + two + three + four
    expectFailure("SELECT ds_quantiles_doubles_estimate(unhex('${wrongMin}'), 0)",
                  "inconsistent exact sketch extrema")
    ["", "010308", exact + "00", exact.substring(0, 80), exact.replaceFirst("020308", "020307"),
     exact.replaceFirst("020308", "020208"), exact.replaceFirst("081A", "081B"),
     exact.replaceFirst("8000", "0300"), header + n4 + nan + four + one + two + three + four,
     header + n4 + one + four + one + nan + three + four].each { value ->
        expectFailure("""SELECT ds_quantiles_doubles_estimate(sk, 0.5) FROM (
            SELECT unhex('${exact}') sk UNION ALL SELECT unhex('${value}')) t""",
            "datasketches_quantiles_doubles_union_agg")
    }

    def noRows = " FROM quantiles_doubles_input WHERE 1 = 0"
    ["NULL", "'0.5'", "true", "-0.01", "1.01", "id", "CAST(NULL AS DOUBLE)"].each { rank ->
        expectFailure("SELECT ds_quantiles_doubles_estimate(sk, ${rank})" + noRows, "requires rank")
    }
    ["NULL", "'other'", "sk"].each { criteria ->
        expectFailure("SELECT ds_quantiles_doubles_estimate(sk, 0.5, ${criteria})" + noRows, "requires search_criteria")
    }
    // A bounded CAST AS CHAR is lowered to substring returning VARCHAR. Use a real CHAR slot.
    ["id", "fixed_sk", "hll_hash('x')"].each { sketch ->
        expectFailure("SELECT ds_quantiles_doubles_estimate(${sketch}, 0.5)" + noRows, "requires a STRING")
    }
    sql "set enable_agg_state = true"
    ["datasketches_quantiles_doubles_union_agg", "ds_quantiles_doubles_estimate",
     "datasketches_quantiles_doubles_estimate"].each { name ->
        expectFailure("SELECT ${name}(sk, 0.5, 64)" + noRows, "requires search_criteria")
        expectFailure("SELECT ${name}(sk, 0.5, 64, 'INCLUSIVE')" + noRows, "Can not found function")
        expectFailure("SELECT ${name}(DISTINCT sk, 0.5)" + noRows, "does not support DISTINCT")
        expectFailure("SELECT ${name}(sk, 0.5) OVER ()" + noRows, "does not support window calls")
        expectFailure("SELECT ${name}_state(sk, 0.5)" + noRows, "Can not found function")
        expectFailure("SELECT ${name}_combine(sk, 0.5)" + noRows, "Can not found function")
        expectFailure("""SELECT ${name}_foreach(sketches, ranks) FROM
                (SELECT array(sk) sketches, array(0.5) ranks FROM quantiles_doubles_input) t""",
                "Unsupport the func")
        expectFailure("""CREATE TABLE quantiles_invalid_state (
            id INT, s AGG_STATE<${name}(STRING, DOUBLE NOT NULL)> GENERIC
            ) AGGREGATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1")""", "does not support AGG_STATE")
    }
}
