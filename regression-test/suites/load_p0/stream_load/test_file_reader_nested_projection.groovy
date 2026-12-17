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

suite("test_file_reader_nested_projection", "p0") {
    // In both files each struct has (unused, kept). Row 1 has NULL parents, row 2
    // has NULL elements, and row 3 has a present all-NULL struct and empty collections.
    ["orc", "parquet"].each { fmt ->
        ["kept", "missing"].each { child ->
            // A missing child still needs the parent NULL bit at every nesting level.
            sql "DROP TABLE IF EXISTS file_reader_nested_projection"
            sql """CREATE TABLE file_reader_nested_projection (
                       id INT NOT NULL,
                       payload STRUCT<${child}:INT>,
                       items ARRAY<STRUCT<${child}:INT>>,
                       attrs MAP<STRING,STRUCT<${child}:INT>>
                   ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                   PROPERTIES("replication_num" = "1")"""
            streamLoad {
                table "file_reader_nested_projection"
                set "format", fmt
                set "strict_mode", "true"
                file "file_reader_nested_projection.${fmt}"
            }
            sql "sync"
            "qt_${fmt}_${child}" """
                SELECT id, payload IS NULL, struct_element(payload, '${child}'),
                       size(items), items[1] IS NULL, items[2] IS NULL,
                       struct_element(items[2], '${child}'),
                       map_size(attrs), attrs['a'] IS NULL, attrs['b'] IS NULL,
                       struct_element(attrs['b'], '${child}')
                FROM file_reader_nested_projection ORDER BY id
            """
        }
    }

    // Only the second field is used by the filter. A NULL parent is distinct
    // from a non-NULL struct with two NULL fields.
    sql "DROP TABLE IF EXISTS file_reader_json_projection"
    sql """CREATE TABLE file_reader_json_projection (
               id INT NOT NULL,
               payload STRUCT<unused:INT,kept:INT>
           ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
           PROPERTIES("replication_num" = "1")"""
    streamLoad {
        table "file_reader_json_projection"
        set "format", "json"
        set "read_json_by_line", "true"
        set "where", "payload IS NULL OR struct_element(payload, 'kept') = 22"
        file "file_reader_nested_projection.json"
        check { result, exception, startTime, endTime ->
            if (exception != null) {
                throw exception
            }
            def response = parseJson(result)
            assertEquals("Success", response.Status)
            assertEquals(2, response.NumberUnselectedRows as int)
            assertEquals(0, response.NumberFilteredRows as int)
        }
    }
    sql "sync"
    qt_json_filter """SELECT id, payload IS NULL, struct_element(payload, 'kept')
                      FROM file_reader_json_projection ORDER BY id"""
}
