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

suite("test_nullable_math") {
    qt_div """
        select number, x div 0, x div 1, x div (-1), x div 7, x div d, 42 div d
        from (
            select number,
                case number when 0 then cast('-9223372036854775808' as bigint)
                            when 1 then null else cast(number as bigint) - 5 end as x,
                case number when 2 then null else cast(number as bigint) - 1 end as d
            from numbers("number" = "9")
        ) t order by number
    """

    qt_math """
        select number, round(ln(x), 6), round(log2(x), 6), round(log10(x), 6),
               round(log(0.5, x), 6), log(1, x), round(log(b, x), 6),
               round(log(b, 8), 6), round(atan2(b, x), 6), round(atan2(x, 1), 6)
        from (
            select number,
                if(number = 6, null, cast(number as double) - 1) as x,
                if(number = 5, null, cast(number as double) - 2) as b
            from numbers("number" = "9")
        ) t order by number
    """

    qt_atan """
        select number, round(atan(y), 6), round(atan(y, 1.0), 6),
               round(atan(1.0, x), 6), round(atan(y, x), 6), round(atan2(y, x), 6)
        from (
            select number, normal_cdf(0, cast(number as double), 1) as y,
                   if(number = 2, null, cast(number as double) - 3) as x
            from numbers("number" = "6")
        ) t order by number
    """
}
