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

suite("test_iceberg_show_views_explicit", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.get("enableIcebergTest"))) {
        return
    }
    spark_iceberg_multi """
        CREATE NAMESPACE IF NOT EXISTS demo.doris_show_iceberg_views;
        USE demo.doris_show_iceberg_views;
        DROP VIEW IF EXISTS v_alpha;
        DROP VIEW IF EXISTS v_beta;
        DROP TABLE IF EXISTS t;
        CREATE TABLE t (x INT) USING iceberg;
        CREATE VIEW v_alpha AS SELECT x FROM t;
        CREATE VIEW v_beta AS SELECT x FROM t;
    """

    String host = config.get("externalEnvIp")
    String restPort = config.get("iceberg_rest_uri_port")
    String minioPort = config.get("iceberg_minio_port")
    sql "DROP CATALOG IF EXISTS test_iceberg_show_views_explicit"
    sql """
        CREATE CATALOG test_iceberg_show_views_explicit PROPERTIES (
            'type' = 'iceberg', 'iceberg.catalog.type' = 'rest',
            'uri' = 'http://${host}:${restPort}',
            's3.access_key' = 'admin', 's3.secret_key' = 'password',
            's3.endpoint' = 'http://${host}:${minioPort}',
            's3.region' = 'us-east-1', 'use_path_style' = 'true')
    """

    def names = spark_iceberg("SHOW VIEWS IN demo.doris_show_iceberg_views").collect { [it[1]] }
            .sort { it[0] }
    def types = names.collect { [it[0], "VIEW"] }
    String db = "test_iceberg_show_views_explicit.doris_show_iceberg_views"
    assertSparkDorisResultEquals(names, sql("SHOW VIEWS FROM ${db}"))
    assertSparkDorisResultEquals(names.findAll { it[0].endsWith("alpha") },
            sql("SHOW VIEWS FROM ${db} LIKE '%alpha'"))
    assertSparkDorisResultEquals(types, sql("SHOW FULL VIEWS FROM ${db}").collect { it.take(2) })

    def previousLimit = sql("SHOW VARIABLES LIKE 'sql_select_limit'")[0][1]
    try {
        sql "SET sql_select_limit = 0"
        assertSparkDorisResultEquals(types, sql("""SHOW FULL VIEWS FROM ${db}
            WHERE (tables.TABLE_NAME LIKE 'v_%' AND TABLE_TYPE = 'VIEW') OR TABLE_NAME = 't'"""))
    } finally {
        sql "SET sql_select_limit = ${previousLimit}"
    }
}
