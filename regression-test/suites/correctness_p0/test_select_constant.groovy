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

suite("test_select_constant") {
    qt_select1 'select 100, "test", date("2021-01-02");'
    qt_select_geo1 'SELECT ST_AsText(ST_Point(123.12345678901234567890,89.1234567890));'
    qt_select2 """select ifnull(cast('2023-01-01' as DATE) ,0);"""

    testFoldConst("""
        select
            cast('-0.0' as double) = cast('0.0' as double),
            cast('-0.0' as double) < cast('0.0' as double),
            cast('-0.0' as double) <=> cast('0.0' as double),
            cast('-0.0' as double) in (cast('0.0' as double)),
            case when cast('-0.0' as double) = cast('0.0' as double) then 'eq' else 'ne' end;
    """)
    testFoldConst("""
        select
            cast('-0.0' as float) = cast('0.0' as float),
            cast('-0.0' as float) < cast('0.0' as float),
            cast('-0.0' as float) <=> cast('0.0' as float),
            cast('-0.0' as float) in (cast('0.0' as float)),
            case when cast('-0.0' as float) = cast('0.0' as float) then 'eq' else 'ne' end;
    """)
}
