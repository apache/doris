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

suite("test_iceberg_vended_credentials", "p0,external") {
    String catalog = "test_iceberg_vended_credentials"
    String maxAge = "iceberg.rest.vended-credentials-max-age-seconds"
    String viewEnabled = "iceberg.rest.view-enabled"
    String properties = """
        'type' = 'iceberg', 'iceberg.catalog.type' = 'rest',
        'uri' = 'https://catalog.example.invalid', 'warehouse' = 'fixture',
        'iceberg.rest.vended-credentials-enabled' = 'true'
    """
    sql "DROP CATALOG IF EXISTS ${catalog}"
    test {
        sql "CREATE CATALOG ${catalog} PROPERTIES (${properties}, '${maxAge}' = '0')"
        exception "${maxAge} must be positive"
    }
    sql "CREATE CATALOG ${catalog} PROPERTIES (${properties}, '${maxAge}' = '60')"
    // SHOW masks credential settings. Check atomic updates with a visible companion property.
    sql "ALTER CATALOG ${catalog} SET PROPERTIES ('${maxAge}' = '300', '${viewEnabled}' = 'false')"
    def showViewEnabled = { sql("SHOW CATALOG ${catalog}").find { it[0] == viewEnabled }[1] }
    assertEquals("false", showViewEnabled())
    test {
        sql "ALTER CATALOG ${catalog} SET PROPERTIES ('${maxAge}' = '-1', '${viewEnabled}' = 'true')"
        exception "${maxAge} must be positive"
    }
    assertEquals("false", showViewEnabled())
}
