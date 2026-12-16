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

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

suite("test_pythonudf_native_module_cache") {
    def runtime_version = getPythonUdfRuntimeVersion()
    def pyPath = """${context.file.parent}/udf_scripts/pyudf.zip"""
    scp_udf_file_to_all_be(pyPath)
    scp_udf_file_to_all_fe(pyPath)

    sql """DROP FUNCTION IF EXISTS py_native_module_cache(INT)"""
    sql """
        CREATE FUNCTION py_native_module_cache(INT) RETURNS STRING PROPERTIES (
            "type" = "PYTHON_UDF",
            "auto_suspend" = "-1",
            "file" = "file://${pyPath}",
            "symbol" = "native_module_cache_test.evaluate",
            "runtime_version" = "${runtime_version}",
            "pool_size" = "1"
        )
    """
    sql """DROP TABLE IF EXISTS test_pythonudf_native_module_cache_input"""
    sql """
        CREATE TABLE test_pythonudf_native_module_cache_input (v INT)
        DISTRIBUTED BY HASH(v) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """INSERT INTO test_pythonudf_native_module_cache_input VALUES (7)"""

    sql """DROP TABLE IF EXISTS test_pythonudf_native_module_cache_results"""
    sql """
        CREATE TABLE test_pythonudf_native_module_cache_results (pid VARCHAR(64), value INT)
        DUPLICATE KEY(pid, value)
        DISTRIBUTED BY HASH(value) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """

    try {
        def firstRes = sql("""SELECT py_native_module_cache(v)
                              FROM test_pythonudf_native_module_cache_input""")[0][0]
        def (firstPid, firstValue) = firstRes.split(":")
        assertEquals("1107", firstValue)
        // Re-evaluating against the single resident worker retains module state and helper imports.
        qt_lazy_import """SELECT CAST(split_part(py_native_module_cache(v), ':', 2) AS INT)
                           FROM test_pythonudf_native_module_cache_input"""

        def ready = new CountDownLatch(4)
        def start = new CountDownLatch(1)
        def workers = (0..<4).collect { worker ->
            extraThread("native-module-cache-${worker}") {
                ready.countDown()
                assertTrue(start.await(60, TimeUnit.SECONDS))
                3.times {
                    sql """INSERT INTO test_pythonudf_native_module_cache_results
                           SELECT split_part(res, ':', 1), CAST(split_part(res, ':', 2) AS INT)
                           FROM (
                               SELECT py_native_module_cache(v) AS res
                               FROM test_pythonudf_native_module_cache_input
                           ) t"""
                }
            }
        }
        try {
            assertTrue(ready.await(60, TimeUnit.SECONDS))
        } finally {
            start.countDown()
        }
        workers.each { it.get(120, TimeUnit.SECONDS) }
        // All concurrent calls must reuse the same BE worker PID and import modules only once.
        qt_concurrent_import """SELECT COUNT(*), COUNT(DISTINCT pid), MIN(value), MAX(value)
                                FROM test_pythonudf_native_module_cache_results"""
        def concurrentPids = sql """SELECT DISTINCT pid FROM test_pythonudf_native_module_cache_results"""
        assertEquals(1, concurrentPids.size())
        assertEquals(firstPid, concurrentPids[0][0])

        def repeatedRes = sql("""SELECT py_native_module_cache(v)
                                 FROM test_pythonudf_native_module_cache_input""")[0][0]
        assertEquals(firstPid, repeatedRes.split(":")[0])
        qt_repeated_import """SELECT CAST(split_part(py_native_module_cache(v), ':', 2) AS INT),
                                      py_native_module_cache(CAST(NULL AS INT))
                               FROM test_pythonudf_native_module_cache_input"""
    } finally {
        try_sql("DROP FUNCTION IF EXISTS py_native_module_cache(INT)")
        try_sql("DROP TABLE IF EXISTS test_pythonudf_native_module_cache_input")
        try_sql("DROP TABLE IF EXISTS test_pythonudf_native_module_cache_results")
    }
}
