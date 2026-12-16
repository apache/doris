/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

suite("test_sliding_collect_set") {
    // Only two values survive deduplication, but each frame copies up to 128 strings.
    qt_sliding_collect_set """
        SELECT /*+ SET_VAR(exec_mem_limit=33554432, enable_reserve_memory=false) */
               COUNT(*), SUM(c), MAX(c)
        FROM (
            SELECT SIZE(COLLECT_SET(s) OVER (
                ORDER BY id ROWS BETWEEN 127 PRECEDING AND CURRENT ROW
            )) AS c
            FROM (
                SELECT number AS id,
                       CAST(CONCAT(REPEAT('a', 2048), CAST(number % 2 AS STRING)) AS STRING) AS s
                FROM numbers("number" = "384")
            ) src
        ) t
    """
}
