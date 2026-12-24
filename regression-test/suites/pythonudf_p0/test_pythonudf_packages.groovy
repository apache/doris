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

suite("test_pythonudf_packages") {
    def runtime = getPythonUdfRuntimeVersion()
    def minorRuntime = runtime.tokenize('.').take(2).join('.')
    for (def item : [["py_package_v1", "packaging==24.1"],
                      ["py_package_v2", "packaging>=24.2,<25"]]) {
        sql "DROP FUNCTION IF EXISTS ${item[0]}(INT)"
        sql """
            CREATE FUNCTION ${item[0]}(INT) RETURNS STRING
            PROPERTIES("type"="PYTHON_UDF", "symbol"="evaluate",
                       "runtime_version"="${item[0] == 'py_package_v2' ? minorRuntime : runtime}", "pool_size"="2",
                       "package"='["${item[1]}"]') AS \$\$
import packaging

def evaluate(value):
    return packaging.__version__ + ':' + str(value)
\$\$
        """
    }
    // Both functions run in one query, with different versions of the same import.
    qt_versions "SELECT py_package_v1(1), py_package_v2(2)"
    qt_nested_constant "SELECT concat(py_package_v1(7), ':ok')"
    qt_cached "SELECT py_package_v2(3), py_package_v1(4)"
    sql "DROP FUNCTION py_package_v1(INT)"
    qt_other_function_survives "SELECT py_package_v2(5)"
    sql """
        CREATE FUNCTION py_package_v1(INT) RETURNS STRING
        PROPERTIES("type"="PYTHON_UDF", "symbol"="evaluate",
                   "runtime_version"="${runtime}", "package"='["packaging==24.2"]') AS \$\$
def evaluate(value):
    import packaging
    return packaging.__version__
\$\$
    """
    qt_recreated "SELECT py_package_v1(1)"

    def zipPath = "${context.file.parent}/udf_scripts/pyudf.zip"
    scp_udf_file_to_all_be(zipPath)
    scp_udf_file_to_all_fe(zipPath)
    sql "DROP FUNCTION IF EXISTS py_package_module(INT)"
    sql """
        CREATE FUNCTION py_package_module(INT) RETURNS STRING
        PROPERTIES("type"="PYTHON_UDF", "symbol"="package_dependency.evaluate",
                   "runtime_version"="${runtime}", "file"="file://${zipPath}",
                   "package"='["packaging==24.1"]')
    """
    qt_module "SELECT py_package_module(6), py_package_v1(1)"

    sql "DROP TABLE IF EXISTS python_package_scan_input"
    sql """CREATE TABLE python_package_scan_input(id INT)
           DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO python_package_scan_input VALUES (1), (2), (3)"
    sql "DROP FUNCTION IF EXISTS py_package_virtual(INT)"
    sql """
        CREATE FUNCTION py_package_virtual(INT) RETURNS INT
        PROPERTIES("type"="PYTHON_UDF", "symbol"="evaluate", "volatility"="immutable",
                   "runtime_version"="${runtime}", "package"='["packaging==24.2"]') AS \$\$
import packaging

def evaluate(value):
    return value if packaging.__version__ == '24.2' else -1
\$\$
    """
    qt_virtual_column """SELECT id FROM python_package_scan_input
                         WHERE py_package_virtual(id + 1) > 0
                           AND abs(py_package_virtual(id + 1)) < 4 ORDER BY id"""
    qt_empty_input "SELECT py_package_virtual(id) FROM python_package_scan_input WHERE id < 0"
    sql "DROP FUNCTION py_package_virtual(INT)"

    sql "DROP TABLE IF EXISTS python_package_mv_input"
    sql """CREATE TABLE python_package_mv_input(id INT)
           DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO python_package_mv_input VALUES (1), (2), (3)"
    sql "DROP FUNCTION IF EXISTS py_package_mv_filter(INT)"
    sql """
        CREATE FUNCTION py_package_mv_filter(INT) RETURNS INT
        PROPERTIES("type"="PYTHON_UDF", "symbol"="evaluate", "volatility"="immutable",
                   "runtime_version"="${runtime}", "package"='["packaging==24.2"]') AS \$\$
import packaging

def evaluate(value):
    return value if packaging.__version__ == '24.2' else -1
\$\$
    """
    createMV("""CREATE MATERIALIZED VIEW python_package_mv AS
                SELECT id AS mid FROM python_package_mv_input WHERE py_package_mv_filter(id) > 1""")
    sql "INSERT INTO python_package_mv_input VALUES (0), (4)"
    qt_materialized_view """SELECT id FROM python_package_mv_input
                            WHERE py_package_mv_filter(id) > 1 ORDER BY id"""

    sql "DROP FUNCTION IF EXISTS py_package_conflict(INT)"
    test {
        sql """
        CREATE FUNCTION py_package_conflict(INT) RETURNS INT
        PROPERTIES("type"="PYTHON_UDF", "symbol"="evaluate",
                   "runtime_version"="${runtime}",
                   "package"='["packaging==24.1", "packaging==24.2"]') AS \$\$
def evaluate(value):
    return value
\$\$
        """
        exception "Failed to resolve Python packages"
    }
    sql "DROP FUNCTION py_package_v1(INT)"
    sql "DROP FUNCTION py_package_v2(INT)"
    sql "DROP FUNCTION py_package_module(INT)"
}
