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

suite("direct_string_length") {
    sql "drop table if exists direct_string_length"
    sql """
        create table direct_string_length (
            id int not null, s string null, v varchar(64) not null, c char(8) not null
        ) duplicate key(id) distributed by hash(id) buckets 1
        properties("replication_num" = "1")
    """
    sql """
        insert into direct_string_length values
          (1, null, '', 'a'), (2, '', 'abc', 'b'), (3, 'abc', '上海', 'c'),
          (4, '中文', 'abc', 'd'), (5, 'a  ', '', 'e'), (6, 'abc', 'é', 'f')
    """
    sql "set experimental_enable_string_length_subcolumn = true"
    explain {
        verbose true
        sql "select avg(length(s)) from direct_string_length where s <> ''"
        contains "virtualColumn=length(s["
    }
    explain {
        verbose true
        sql "select s, length(s), length(c) from direct_string_length"
        notContains "virtualColumn=length("
    }
    qt_nullable "select id, length(s) from direct_string_length order by id"
    qt_varchar "select id, length(v) from direct_string_length where id in (1, 3, 6) order by id"
    qt_shared """
        select id % 2, avg(length(s)), count(*) from direct_string_length
        where s <> '' group by id % 2 order by 1
    """
    qt_mixed "select id, s, length(s), length(c) from direct_string_length order by id"
    sql "set enable_no_need_read_data_opt = false"
    qt_fallback "select id, length(s) from direct_string_length where length(s) > 0 order by id"
}
