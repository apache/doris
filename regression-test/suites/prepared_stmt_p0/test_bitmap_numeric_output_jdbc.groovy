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

import com.mysql.cj.jdbc.ServerPreparedStatement

import java.math.BigInteger

suite("test_bitmap_numeric_output_jdbc", "p0") {
    def cases = [
        ["min", "select bitmap_min(bitmap_from_string('18446744073709551615')), cast('18446744073709551615' as LARGEINT)", true],
        ["max", "select bitmap_max(bitmap_from_string('18446744073709551615')), cast('18446744073709551615' as LARGEINT)", true],
        ["member", "select member, cast('18446744073709551615' as LARGEINT) from (select bitmap_from_string('18446744073709551615') b) s lateral view explode_bitmap(b) e as member", true],
        ["unnest", "select member, cast('18446744073709551615' as LARGEINT) from (select unnest(bitmap_from_string('18446744073709551615')) member) s", true],
        ["array", "select bitmap_to_array(bitmap_from_string('9223372036854775808,18446744073709551615')), array(cast('9223372036854775808' as LARGEINT), cast('18446744073709551615' as LARGEINT))", false],
        ["small", "select bitmap_max(to_bitmap(20)), cast(20 as LARGEINT)", true],
        ["null", "select bitmap_min(bitmap_empty()), cast(NULL as LARGEINT)", true]
    ]
    def convertRow = { row, meta, boolean scalar ->
        def observed = [row[0], row[1],
            meta.getColumnType(1) == meta.getColumnType(2),
            meta.getColumnTypeName(1) == meta.getColumnTypeName(2),
            meta.getColumnClassName(1) == meta.getColumnClassName(2),
            meta.getColumnType(1), meta.getColumnTypeName(1), meta.getColumnClassName(1)]
        if (scalar) {
            observed.addAll([
                row[0] == null ? null : row[0].getClass().name,
                row[1] == null ? null : row[1].getClass().name,
                row[0] == null ? null : new BigInteger(row[0].toString()).toString()
            ])
        }
        return observed
    }
    cases.each { entry ->
        quickRunTest("text_${entry[0]}", entry[1], false, { row, meta -> convertRow(row, meta, entry[2]) })
    }
    String url = getServerPrepareJdbcUrl(context.config.jdbcUrl, context.dbName) +
            "&emulateUnsupportedPstmts=false"
    connect(context.config.jdbcUser, context.config.jdbcPassword, url) {
        cases.each { entry ->
            def statement = prepareStatement(entry[1])
            try {
                quickRunTest("prepared_${entry[0]}", statement, false, { row, meta ->
                    convertRow(row, meta, entry[2]) + [statement instanceof ServerPreparedStatement]
                })
            } finally {
                statement.close()
            }
        }
    }
}
