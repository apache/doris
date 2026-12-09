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

suite("test_nullable_aggregation_v2_migration") {
    sql "set enable_agg_state=true"
    sql "drop table if exists nullable_v2_input"
    sql """
        create table nullable_v2_input (
            id int not null, g int, v bigint, d decimal(27,9), w double, s string
        ) duplicate key(id) distributed by hash(id) buckets 4
        properties("replication_num"="1")
    """
    sql """
        insert into nullable_v2_input
        select number, number % 7,
               if(number % 7=6 or number % 5=0, null, number % 101),
               if(number % 7=6 or number % 5=0, null, cast(number % 101 as decimal(27,9))/100),
               if(number % 7=6 or number % 11=0, null, cast(number % 5+1 as double)),
               if(number % 7=6 or number % 5=0, null,
                  concat(repeat('wide-',128),cast(number % 11 as string)))
        from numbers("number"="16000")
    """

    sql "set agg_phase=2"
    order_qt_ordered_distinct """
        select group_concat(distinct s order by s desc separator ',')
        from (select number id,if(number=3,null,if(number%2=0,'b','a')) s
              from numbers("number"="4")) t
    """
    order_qt_empty """
        select sum(v),avg(v),min(v),max(v),count(v),count(*)
        from nullable_v2_input where id<0
    """
    order_qt_window """
        select id,v,sum(v) over(order by id rows between 1 preceding and current row),
               avg(v) over(order by id rows between 1 preceding and current row)
        from nullable_v2_input where id<24
    """
    order_qt_combine """
        select g,sum_finalize(s),avg_finalize(a),count_finalize(c),min_finalize(m),
               avg_weighted_finalize(w)
        from (select g,sum_combine(v) s,avg_combine(d) a,count_combine(v) c,
                     min_combine(s) m,avg_weighted_combine(cast(v as double),w) w
              from nullable_v2_input group by g) p
    """

    // The published session variable remains accepted, but cannot select a V1 executor.
    for (boolean oldSwitch : [false, true]) {
        sql "set enable_aggregate_function_null_v2=${oldSwitch}"
        "order_qt_retired_switch_${oldSwitch}"("""
            select g,sum(v),avg_weighted(cast(v as double),w)
            from nullable_v2_input group by g
        """)
    }
}
