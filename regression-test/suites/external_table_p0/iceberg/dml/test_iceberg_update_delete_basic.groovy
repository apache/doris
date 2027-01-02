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

import org.apache.doris.regression.action.ProfileAction

suite("test_iceberg_update_delete_basic", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("Iceberg test is disabled")
        return
    }

    String catalogName = "test_iceberg_update_delete_basic"
    String dbName = "test_update_delete_basic_db"
    String tableName = "test_update_delete_basic_tbl"
    String tableNamePartition = "test_update_delete_basic_tbl_par"
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")

    sql """drop catalog if exists ${catalogName}"""
    sql """
        create catalog if not exists ${catalogName} properties (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "http://${externalEnvIp}:${restPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.endpoint" = "http://${externalEnvIp}:${minioPort}",
            "s3.region" = "us-east-1"
        )
    """

    sql """switch ${catalogName}"""
    sql """create database if not exists ${dbName}"""
    sql """use ${dbName}"""

    // Delete files must be recorded under the table's own data location (s3a:// in this fixture), not
    // under the s3:// address BE writes them at.
    def dataLocationOf = { String table ->
        String ddl = sql("""show create table ${table}""")[0][1]
        def matcher = ddl =~ /LOCATION '([^']+)'/
        assert matcher.find() : "no LOCATION in ${ddl}"
        return matcher.group(1) + "/data/"
    }

    def formats = ["parquet", "orc"]
    for (String format : formats) {
        logger.info("Run update/delete test with format ${format}")
        String formatTableName = "${tableName}_${format}"
        String formatTableNamePartition = "${tableNamePartition}_${format}"

        sql """drop table if exists ${formatTableName}"""
        sql """
            CREATE TABLE ${formatTableName} (
                id INT,
                name STRING,
                age INT
            ) ENGINE=iceberg
            PROPERTIES (
                "format-version" = "2",
                "write.format.default" = "${format}",
                "write.delete.mode" = "merge-on-read",
                "write.update.mode" = "merge-on-read",
                "write.merge.mode" = "merge-on-read"
            )
        """

        sql """
            INSERT INTO ${formatTableName} VALUES
            (1, 'Alice', 25),
            (2, 'Bob', 30),
            (3, 'Charlie', 35)
        """

        def q01 = "qt_${format}_q01"
        "${q01}" """UPDATE ${formatTableName} SET name = 'Updated' WHERE id = 1"""
        def q02 = "order_qt_${format}_q02"
        "${q02}" """SELECT * FROM ${formatTableName}"""
        // assertEquals(1, updated.size())
        // assertEquals("Updated", updated[0][0])

        def q03 = "qt_${format}_q03"
        "${q03}" """DELETE FROM ${formatTableName} WHERE id = 2"""
        def q04 = "order_qt_${format}_q04"
        "${q04}" """SELECT * FROM ${formatTableName}"""
        // assertEquals(2, countAfterDelete[0][0])

        def deleteFiles = sql """
            SELECT file_path, file_format
            FROM ${catalogName}.${dbName}.${formatTableName}\$delete_files
        """
        assert deleteFiles.size() > 0 : "Delete files should be created for ${formatTableName}"
        String dataLocation = dataLocationOf(formatTableName)
        for (def row : deleteFiles) {
            String filePath = row[0].toString()
            String fileFormat = row[1].toString()
            assert filePath.startsWith(dataLocation + "delete_pos_") : "${filePath} is not under ${dataLocation}"
            assert filePath.endsWith(format == "parquet" ? ".parquet" : ".orc")
            assert fileFormat.equalsIgnoreCase(format)
        }

        sql """drop table if exists ${formatTableNamePartition}"""
        sql """
            CREATE TABLE ${formatTableNamePartition} (
                id INT,
                name STRING,
                age INT,
                dt DATE
            ) ENGINE=iceberg
            PARTITION BY LIST (DAY(dt)) ()
            PROPERTIES (
                "format-version" = "2",
                "write.format.default" = "${format}",
                "write.delete.mode" = "merge-on-read",
                "write.update.mode" = "merge-on-read",
                "write.merge.mode" = "merge-on-read"
            )
        """

        sql """
            INSERT INTO ${formatTableNamePartition} VALUES
            (10, 'Ann', 20, '2024-01-01'),
            (11, 'Ben', 21, '2024-01-02'),
            (12, 'Cat', 22, '2024-01-03')
        """

        def q06 = "qt_${format}_q06"
        "${q06}" """UPDATE ${formatTableNamePartition} SET name = 'UpdatedP' WHERE id = 10"""
        def q07 = "order_qt_${format}_q07"
        "${q07}" """SELECT * FROM ${formatTableNamePartition}"""

        def q08 = "qt_${format}_q08"
        "${q08}" """DELETE FROM ${formatTableNamePartition} WHERE id = 11"""
        def q09 = "order_qt_${format}_q09"
        "${q09}" """SELECT * FROM ${formatTableNamePartition}"""

        def partitionDeleteFiles = sql """
            SELECT file_path, file_format
            FROM ${catalogName}.${dbName}.${formatTableNamePartition}\$delete_files
        """
        assert partitionDeleteFiles.size() > 0 : "Delete files should be created for ${formatTableNamePartition}"
        String partitionDataLocation = dataLocationOf(formatTableNamePartition)
        for (def row : partitionDeleteFiles) {
            String filePath = row[0].toString()
            String fileFormat = row[1].toString()
            assert filePath.startsWith(partitionDataLocation + "delete_pos_") :
                    "${filePath} is not under ${partitionDataLocation}"
            assert filePath.endsWith(format == "parquet" ? ".parquet" : ".orc")
            assert fileFormat.equalsIgnoreCase(format)
        }

        sql """drop table if exists ${formatTableName}"""
        sql """drop table if exists ${formatTableNamePartition}"""
    }

    sql "DROP TABLE IF EXISTS test_orc_bigint_extremes"
    sql """
        CREATE TABLE test_orc_bigint_extremes (id INT, value BIGINT) ENGINE=iceberg
        PROPERTIES ("format-version" = "2", "write.format.default" = "orc")
    """
    // Include INT64_MIN in a short tail so ORC chooses its encoding while closing the file.
    sql """
        INSERT INTO test_orc_bigint_extremes VALUES
        (1, -1), (2, 0), (3, -9223372036854775808),
        (4, -1), (5, 0), (6, 1), (7, 9223372036854775807)
    """
    sql "REFRESH TABLE test_orc_bigint_extremes"
    order_qt_orc_bigint_extremes "SELECT id, value FROM test_orc_bigint_extremes ORDER BY id"

    def savedLazy = sql("SELECT @@enable_orc_lazy_materialization")[0][0]
    def savedZone = sql("SELECT @@time_zone")[0][0]
    try {
        sql "SET time_zone = 'Asia/Shanghai'"
        sql "DROP TABLE IF EXISTS orc_pre_epoch_update"
        sql """
            CREATE TABLE orc_pre_epoch_update (id INT, amount INT, event_time DATETIME(6))
            ENGINE=iceberg PROPERTIES ("format-version" = "2", "write.format.default" = "orc")
        """
        String whole = "1969-12-31 23:59:55.000000"
        String fractional = "1969-12-31 23:59:57.123456"
        sql """
            INSERT INTO orc_pre_epoch_update VALUES
            (0, 5, '${whole}'), (1, 5, '${fractional}'), (2, 5, '${whole}'), (3, 5, '${fractional}')
        """
        sql "REFRESH TABLE orc_pre_epoch_update"
        for (boolean lazy : [false, true]) {
            sql "SET enable_orc_lazy_materialization = ${lazy}"
            def query = "order_qt_orc_pre_epoch_before_${lazy ? 'lazy' : 'dense'}"
            "${query}" """SELECT id, amount, CAST(event_time AS STRING)
                          FROM orc_pre_epoch_update WHERE id IN (1, 2) ORDER BY id"""
        }

        sql "SET enable_orc_lazy_materialization = true"
        sql "UPDATE orc_pre_epoch_update SET amount = NULL WHERE id IN (1, 2)"
        sql "REFRESH TABLE orc_pre_epoch_update"
        order_qt_orc_pre_epoch_after_lazy """SELECT id, amount, CAST(event_time AS STRING)
                                           FROM orc_pre_epoch_update WHERE id IN (1, 2) ORDER BY id"""
        // Both updated rows match the query above. Select just one to force a rejection in the new file.
        String token = "orc_lazy_" + UUID.randomUUID().toString().replace("-", "")
        order_qt_orc_pre_epoch_after_filtered """
            SELECT /*+ SET_VAR(enable_profile=true, profile_level=2) */
                id, amount, CAST(event_time AS STRING) AS ${token}
            FROM orc_pre_epoch_update WHERE id = 2
        """
        String profile = new ProfileAction(context).getProfileBySql(token, ["OrcFilteredRowsByLazyRead"])
        assertTrue((profile =~ /OrcFilteredRowsByLazyRead:\s+(?:sum\s+)?[1-9]/).find(),
                "Expected ORC lazy filtering after UPDATE")
        // Read the new snapshot without lazy filtering to catch any shift persisted by UPDATE.
        sql "SET enable_orc_lazy_materialization = false"
        order_qt_orc_pre_epoch_after_dense """SELECT id, amount, CAST(event_time AS STRING)
                                            FROM orc_pre_epoch_update ORDER BY id"""
    } finally {
        sql "SET enable_orc_lazy_materialization = ${savedLazy}"
        sql "SET time_zone = '${savedZone}'"
    }

    sql """drop database if exists ${dbName} force"""
    sql """drop catalog if exists ${catalogName}"""
}
