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

suite("test_round_numeric_boundaries", "p0") {
    // FE must reject the BE-invalid scale before NULL propagation removes the function.
    // These checks need no table or input rows.
    def roundingFunctions = ["round", "round_bankers", "truncate", "floor", "ceil", "dround", "dfloor", "dceil"]
    roundingFunctions.each { function ->
        test {
            sql "select ${function}(null, -32769)"
            exception "Scale argument for function"
        }
        test {
            sql "select ${function}(cast(1 as double), 32768)"
            exception "Scale argument for function"
        }
        test {
            sql "select ${function}(cast(1 as double), -32769)"
            exception "Scale argument for function"
        }
        for (String scale : ["32768.5", "-32769.5", "cast(32768.5 as double)", "'32768'"]) {
            test {
                sql "select ${function}(cast(1 as double), ${scale})"
                exception "Scale argument for function"
            }
            test {
                sql "select ${function}(cast(null as double), ${scale})"
                exception "Scale argument for function"
            }
        }
    }

    // One stored row supplies the source cases' scale and DOUBLE boundary values.
    sql "drop table if exists test_round_numeric_boundaries"
    sql """create table test_round_numeric_boundaries (
        k int, i int, n bigint, x double
    ) duplicate key(k) distributed by hash(k) buckets 1
    properties("replication_num" = "1")"""
    sql "insert into test_round_numeric_boundaries values (0, -2147483648, -1, 1e-310)"

    // A column keeps rounding on BE. A literal exercises FE with the same value.
    // The decimal factor for scale -20 must be 10^20, not UINT64_MAX.
    order_qt_round_column """select round(cast('1e19' as double) + n, -20),
        round_bankers(cast('1e19' as double) + n, -20),
        truncate(cast('1e19' as double) + n, -20),
        floor(cast('1e19' as double) + n, -20),
        ceil(cast('1e19' as double) + n, -20)
        from test_round_numeric_boundaries"""
    order_qt_round_literal "select round(cast('1e19' as double), -20)"
    // A decimal unit retains precision when its reciprocal overflows DOUBLE.
    order_qt_positive_rounding """select round(x, 309) = 0, round_bankers(x, 309) = 0,
        truncate(x, 309) = 0, floor(x, 309) = 0,
        ceil(x, 309) = cast('1e-309' as double),
        floor(-x, 309) = cast('-1e-309' as double), ceil(-x, 309) = 0,
        round(x, 32767) = x from test_round_numeric_boundaries"""
    // The threshold input times 10^20 rounds to exactly 2^54; a strict product
    // cutoff misses it. Compare BE with FE, then cover 47.5 in the other shapes.
    def identityChecks = roundingFunctions.collect { function ->
        "${function}(v, 20) = ${function}(cast('0.00018014398509481986' as double), 20)"
    }.join(", ")
    order_qt_positive_identity_vec_const """select ${identityChecks}
        from (select cast('0.00018014398509481986' as double) + k v from test_round_numeric_boundaries) t"""
    identityChecks = roundingFunctions.collect { function ->
        "${function}(v, p) = v"
    }.join(", ")
    order_qt_positive_identity_vec_vec """select ${identityChecks}
        from (select cast('-47.5' as double) + k v, 20 + k p
              from test_round_numeric_boundaries) t"""
    identityChecks = roundingFunctions.collect { function ->
        "${function}(cast('47.5' as double), 20 + k) = cast('47.5' as double)"
    }.join(", ")
    order_qt_positive_identity_const_vec "select ${identityChecks} from test_round_numeric_boundaries"
    // The -20 decimal unit is below half this finite value's inward ULP. A lossy
    // divide/multiply round trip must not change it, even when the result is finite.
    identityChecks = roundingFunctions.collect { function ->
        "${function}(v, -20) = v"
    }.join(", ")
    order_qt_negative_identity_vec_const """select ${identityChecks}
        from (select cast('9.999999999999999e39' as double) + k v
              from test_round_numeric_boundaries) t"""
    identityChecks = roundingFunctions.collect { function ->
        "${function}(v, p) = v"
    }.join(", ")
    order_qt_negative_identity_vec_vec """select ${identityChecks}
        from (select cast('-9.999999999999999e39' as double) + k v, -20 + k p
              from test_round_numeric_boundaries) t"""
    identityChecks = roundingFunctions.collect { function ->
        "${function}(cast('9.999999999999999e39' as double), -20 + k) = cast('9.999999999999999e39' as double)"
    }.join(", ")
    order_qt_negative_identity_const_vec "select ${identityChecks} from test_round_numeric_boundaries"
    // Dividing by 10^20 in DOUBLE creates false .5 and integral quotients.
    // Keep these values on BE and compare exact results across dispatcher shapes.
    order_qt_negative_ties_vec_const """select round(v, -20) = v, round(-v, -20) = -v,
        round_bankers(w, -20) = w, round_bankers(-w, -20) = -w,
        ceil(u, -20) = cast('3.323069989462298e35' as double),
        floor(-u, -20) = cast('-3.323069989462298e35' as double)
        from (select cast('3.323069989462296e35' as double) + k v,
                     cast('3.323069989462299e35' as double) + k w,
                     cast('3.323069989462297e35' as double) + k u
              from test_round_numeric_boundaries) t"""
    order_qt_negative_ties_vec_vec """select round(v, p) = v, round(-v, p) = -v,
        round_bankers(w, p) = w, round_bankers(-w, p) = -w,
        ceil(u, p) = cast('3.323069989462298e35' as double),
        floor(-u, p) = cast('-3.323069989462298e35' as double)
        from (select cast('3.323069989462296e35' as double) + k v,
                     cast('3.323069989462299e35' as double) + k w,
                     cast('3.323069989462297e35' as double) + k u, -20 + k p
              from test_round_numeric_boundaries) t"""
    order_qt_negative_ties_const_vec """select
        round(cast('3.323069989462296e35' as double), -20 + k) = cast('3.323069989462296e35' as double),
        round(cast('-3.323069989462296e35' as double), -20 + k) = cast('-3.323069989462296e35' as double),
        round_bankers(cast('3.323069989462299e35' as double), -20 + k) = cast('3.323069989462299e35' as double),
        round_bankers(cast('-3.323069989462299e35' as double), -20 + k) = cast('-3.323069989462299e35' as double),
        ceil(cast('3.323069989462297e35' as double), -20 + k) = cast('3.323069989462298e35' as double),
        floor(cast('-3.323069989462297e35' as double), -20 + k) = cast('-3.323069989462298e35' as double)
        from test_round_numeric_boundaries"""
    order_qt_negative_genuine_ties """select round(v, -20) = cast('3e20' as double),
        round(-v, -20) = cast('-3e20' as double),
        round_bankers(v, -20) = cast('2e20' as double),
        round_bankers(-v, -20) = cast('-2e20' as double)
        from (select cast('2.5e20' as double) + k v from test_round_numeric_boundaries) t"""
    // The fractional quotient .499988... becomes .5 even in x86 long double.
    order_qt_negative_near_halfway """select
        round(v, -20) = cast('3.323069989462574e35' as double),
        round(-v, -20) = cast('-3.323069989462574e35' as double),
        round(v, p) = cast('3.323069989462574e35' as double),
        round(-v, p) = cast('-3.323069989462574e35' as double),
        round(cast('3.3230699894625745e35' as double), p) = cast('3.323069989462574e35' as double),
        round(cast('-3.3230699894625745e35' as double), p) = cast('-3.323069989462574e35' as double)
        from (select cast('3.3230699894625745e35' as double) + k v, -20 + k p
              from test_round_numeric_boundaries) t"""
    // The quotient underflows to negative zero. Check its sign, since -0 = 0.
    order_qt_ceil_negative_zero_vec_const """select signbit(ceil(v, -308)), signbit(dceil(v, -308)),
        ceil(v, -308) = 0, ceil(-v, -308) = cast('1e308' as double)
        from (select cast('-1e-300' as double) + k v from test_round_numeric_boundaries) t"""
    order_qt_ceil_negative_zero_vec_vec """select signbit(ceil(v, p)), signbit(dceil(v, p)),
        ceil(v, p) = 0, ceil(-v, p) = cast('1e308' as double)
        from (select cast('-1e-300' as double) + k v, -308 + k p
              from test_round_numeric_boundaries) t"""
    order_qt_ceil_negative_zero_const_vec """select signbit(ceil(cast('-1e-300' as double), -308 + k)),
        signbit(dceil(cast('-1e-300' as double), -308 + k)) from test_round_numeric_boundaries"""
    // 10^-323 exceeds twice DOUBLE_DENORM_MIN. A DOUBLE-rounded unit creates
    // a false tie for ROUND and a false exact multiple for FLOOR and CEIL.
    order_qt_positive_last_place """select round(v, 323) = 0, round(-v, 323) = 0,
        round_bankers(3 * v, 323) = cast('1e-323' as double), truncate(2 * v, 323) = 0,
        floor(2 * v, 323) = 0, ceil(-2 * v, 323) = 0,
        ceil(v, 323) = cast('1e-323' as double), floor(-v, 323) = cast('-1e-323' as double)
        from (select cast('4.9406564584124654e-324' as double) + k v
              from test_round_numeric_boundaries) t"""
    // These aliases must reach the same BE rounding implementation with a column argument.
    order_qt_rounding_aliases """select dround(cast('1e19' as double) + k, -20),
        dfloor(cast('1e19' as double) + k, -20), dceil(cast('1e19' as double) + k, -20)
        from test_round_numeric_boundaries"""
    // The factor 10^293 and both positive-scale boundaries must remain exact
    // until the rounding direction is decided. Check all three argument shapes.
    def exactBoundaries = [
        ["ceil", "1.797693134862315e308", -293],
        ["floor", "-1.797693134862315e308", -293],
        ["round", "5e36", -36],
        ["round_bankers", "-5e36", -36],
        ["round", "3.051757812500016e-05", 20],
        ["round_bankers", "-3.051757812500016e-05", 20],
        ["ceil", "4.8929891602228e-296", 310],
        ["floor", "-4.8929891602228e-296", 310]
    ]
    def exactChecks = exactBoundaries.collect { function, value, scale ->
        "${function}(cast('${value}' as double) + k, ${scale}) = cast('${value}' as double)"
    }.join(", ")
    order_qt_exact_boundaries_vec_const "select ${exactChecks} from test_round_numeric_boundaries"
    exactChecks = exactBoundaries.collect { function, value, scale ->
        "${function}(cast('${value}' as double) + k, ${scale} + k) = cast('${value}' as double)"
    }.join(", ")
    order_qt_exact_boundaries_vec_vec "select ${exactChecks} from test_round_numeric_boundaries"
    exactChecks = exactBoundaries.collect { function, value, scale ->
        "${function}(cast('${value}' as double), ${scale} + k) = cast('${value}' as double)"
    }.join(", ")
    order_qt_exact_boundaries_const_vec "select ${exactChecks} from test_round_numeric_boundaries"
    // FE folding and BE execution must round the same binary input, rather than
    // treating the shortest decimal rendering (for example 1e35) as exact.
    def foldingChecks = []
    for (def input : [["1e35", -20], ["1e34", -19], ["1.797693134862315e308", -293],
                      ["5e36", -36], ["3.051757812500016e-05", 20],
                      ["4.8929891602228e-296", 310], ["4.9406564584124654e-324", 323]]) {
        roundingFunctions.each { function ->
            foldingChecks.add("${function}(cast('${input[0]}' as double) + k, ${input[1]})"
                + " = ${function}(cast('${input[0]}' as double), ${input[1]})")
        }
    }
    order_qt_folding_matches_columns "select ${foldingChecks.join(', ')} from test_round_numeric_boundaries"
    order_qt_folded_binary_floor """select
        floor(cast('1e35' as double), -20) = cast('9.99999999999999e34' as double),
        floor(cast('1e35' as double) + k, -20) = cast('9.99999999999999e34' as double),
        signbit(ceil(cast('-1e-300' as double), -308)) from test_round_numeric_boundaries"""
    test {
        sql "select floor(cast(-1 as double) + k, -309) from test_round_numeric_boundaries"
        exception "Arithmetic overflow"
    }
    // FE and BE use the same signed 16-bit scale. Constant folding must not hide an invalid scale.
    roundingFunctions.each { function ->
        test {
            sql "select ${function}(cast(1 as double), i) from test_round_numeric_boundaries"
            exception "Scale argument for function"
        }
    }
}
