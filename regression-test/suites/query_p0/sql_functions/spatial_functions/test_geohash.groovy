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


suite("test_geohash") {
    def encoded = sql """select st_geohash(-5.6, 42.6, 5), st_geohash(0, 0, 1),
                                st_geohash(-180, -90, 1), st_geohash(180, 90, 12)"""
    assertEquals(["ezs42", "s", "0", "zzzzzzzzzzzz"], encoded[0])

    def decoded = sql """select st_longfromgeohash('ezs42'), st_latfromgeohash('EZS42')"""
    assertEquals([-5.625d, 42.5830078125d], decoded[0])

    test {
        sql "select st_geohash(st_point(-5.6, 42.6), 5)"
        exception "Can not found function 'st_geohash'"
    }
    test {
        sql "select st_pointfromgeohash('ezs42')"
        exception "Can not found function 'st_pointfromgeohash'"
    }

    def invalid = sql """select st_geohash(181, 0, 5), st_geohash(0, -91, 5),
                                st_geohash(0, 0, 0), st_geohash(0, 0, 13),
                                st_geohash(0, null, 5), st_geohash(null, 0, 5),
                                st_longfromgeohash(''), st_latfromgeohash('a'),
                                st_longfromgeohash('0000000000000'), st_latfromgeohash(null)"""
    assertEquals([null] * 10, invalid[0])

    def rows = sql """select number, hash,
                             st_geohash(st_longfromgeohash(hash), st_latfromgeohash(hash), number)
                      from (select number, st_geohash(-5.6, 42.6, number) as hash
                            from numbers("number" = "14")) t order by number"""
    assertEquals(14, rows.size())
    rows.eachWithIndex { row, precision ->
        def expected = precision in 1..12 ? "ezs42e44yx96".take(precision) : null
        assertEquals(expected, row[1])
        assertEquals(expected, row[2])
    }
}
