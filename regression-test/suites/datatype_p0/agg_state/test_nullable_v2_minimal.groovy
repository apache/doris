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

suite("test_nullable_v2_minimal") {
    // Four rows cover every NULL pair. The constant arguments also cover mixed
    // nullable/nonnullable input types without adding more rows.
    order_qt_variadic_positions """
        select avg_weighted(v,w),avg_weighted(v,cast(1 as double)),
               avg_weighted(cast(1 as double),w)
        from (select cast(if(number in (1,3),null,if(number=0,10,20)) as double) v,
                     cast(if(number in (2,3),null,if(number=0,1,2)) as double) w
              from numbers("number"="4")) t
    """

    // One NULL row distinguishes an all-NULL aggregate from COUNT(*).
    order_qt_all_null """
        select sum(v),avg(v),min(v),max(v),count(v),count(*)
        from (select cast(null as bigint) v) t
    """
    // No input must also leave SUM/AVG/MIN/MAX NULL and both counts zero.
    order_qt_empty_input """
        select sum(v),avg(v),min(v),max(v),count(v),count(*)
        from (select cast(null as bigint) v) t where false
    """

    // Three rows move the window from all NULL to valid and back to all NULL.
    order_qt_window """
        select number,sum(v) over(order by number rows between current row and current row),
               avg(v) over(order by number rows between current row and current row),
               avg_weighted(cast(v as double),cast(1 as double))
                   over(order by number rows between current row and current row)
        from (select number,if(number=1,cast(7 as bigint),null) v
              from numbers("number"="3")) t
    """

    // One valid string and one NULL check the generic collection and topn paths.
    order_qt_collections """
        select array_sort(collect_set(s)),topn(s,1)
        from (select if(number=0,'a',null) s from numbers("number"="2")) t
    """

}
