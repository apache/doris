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

suite("test_iceberg_view_default_database", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.get("enableIcebergTest"))) {
        return
    }

    // Spark saves the active namespace and omits the catalog when it owns the view.
    spark_iceberg_multi """
        CREATE NAMESPACE IF NOT EXISTS demo.doris_view_default_source;
        CREATE NAMESPACE IF NOT EXISTS demo.doris_view_default_store;
        DROP VIEW IF EXISTS demo.doris_view_default_store.v;
        DROP VIEW IF EXISTS demo.doris_view_default_store.renamed;
        DROP TABLE IF EXISTS demo.doris_view_default_source.t;
        DROP TABLE IF EXISTS demo.doris_view_default_store.t;
        CREATE TABLE demo.doris_view_default_source.t (x INT) USING iceberg;
        CREATE TABLE demo.doris_view_default_store.t (x INT) USING iceberg;
        INSERT INTO demo.doris_view_default_source.t VALUES (10), (11);
        INSERT INTO demo.doris_view_default_store.t VALUES (100), (101);
        USE demo.doris_view_default_source;
        CREATE VIEW demo.doris_view_default_store.v AS SELECT x FROM t;
        CREATE VIEW demo.doris_view_default_store.renamed (a, b, c) AS
            SELECT x AS first_x, x AS second_x, x + 100 AS shifted_x FROM t;
    """

    String host = config.get("externalEnvIp")
    String restPort = config.get("iceberg_rest_uri_port")
    String minioPort = config.get("iceberg_minio_port")
    sql "DROP CATALOG IF EXISTS test_iceberg_view_default_database"
    sql """
        CREATE CATALOG test_iceberg_view_default_database PROPERTIES (
            'type' = 'iceberg', 'iceberg.catalog.type' = 'rest',
            'uri' = 'http://${host}:${restPort}',
            's3.access_key' = 'admin', 's3.secret_key' = 'password',
            's3.endpoint' = 'http://${host}:${minioPort}',
            's3.region' = 'us-east-1', 'use_path_style' = 'true')
    """

    def sourceRows = spark_iceberg "SELECT x FROM demo.doris_view_default_source.t ORDER BY x"
    def viewRows = sql "SELECT x FROM test_iceberg_view_default_database.doris_view_default_store.v ORDER BY x"
    assertSparkDorisResultEquals(sourceRows, viewRows)

    // The first two positions share a source. The third detects a projection that always reads the first slot.
    def sparkRows = spark_iceberg "SELECT a, b, c FROM demo.doris_view_default_store.renamed ORDER BY a"
    def dorisRows = sql """
        SELECT a, b, c FROM test_iceberg_view_default_database.doris_view_default_store.renamed ORDER BY a
    """
    assertSparkDorisResultEquals(sparkRows, dorisRows)
    test {
        sql "SELECT first_x FROM test_iceberg_view_default_database.doris_view_default_store.renamed"
        exception "Unknown column"
    }
}
