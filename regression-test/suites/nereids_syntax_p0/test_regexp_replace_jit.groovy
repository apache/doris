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


suite("test_regexp_replace_jit") {
    sql "DROP TABLE IF EXISTS regexp_replace_jit_urls"
    sql """
        CREATE TABLE regexp_replace_jit_urls (id INT NOT NULL, url STRING)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num" = "1")
    """
    sql """
        INSERT INTO regexp_replace_jit_urls VALUES
            (1, 'https://www.example.com/path'),
            (2, 'https://www./'),
            (3, 'https://example.com'),
            (4, 'https://例子.test/path'),
            (5, 'https:///path'),
            (6, NULL),
            (7, 'https://123456789012345678901234567890.example/path')
    """
    order_qt_q28 '''
        SELECT id,
               regexp_replace(url, '^https?://(?:www\\\\.)?([^/]+)/.*$', '\\\\1'),
               regexp_replace_one(url, '^https?://(?:www\\\\.)?([^/]+)/.*$', '\\\\1')
        FROM regexp_replace_jit_urls
    '''
    order_qt_fallback '''
        SELECT id, regexp_replace(url, '^https?://(?:www\\\\.)?([^/]+?)/.*$', '\\\\1')
        FROM regexp_replace_jit_urls
    '''
    order_qt_valid_utf8 '''
        WITH inputs AS (
            SELECT number AS n,
                   CONCAT('https://a/',
                          unhex(IF(number = 0, 'F09F9880', 'C3A9'))) AS url
            FROM numbers("number" = "2")
        )
        SELECT n, HEX(url),
               HEX(regexp_replace(url, '^https?://(?:www\\\\.)?([^/]+)/.*$', '\\\\1'))
        FROM inputs
        ORDER BY n
    '''
}
