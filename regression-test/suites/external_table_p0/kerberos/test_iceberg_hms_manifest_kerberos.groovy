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

suite("test_iceberg_hms_manifest_kerberos", "p0,external,kerberos,external_docker,external_docker_kerberos") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableKerberosTest"))) {
        return
    }
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12)
    String database = "manifest_auth_${suffix}"
    def fixtures = [
        [catalog: "iceberg_manifest_a_${suffix}", realm: "LABS.TERADATA.COM", host: "hadoop-master",
         hmsPort: 9583, hdfsPort: 8520, keytab: "hive-presto-master.keytab"],
        [catalog: "iceberg_manifest_b_${suffix}", realm: "OTHERREALM.COM", host: "hadoop-master-2",
         hmsPort: 9683, hdfsPort: 8620, keytab: "other-hive-presto-master.keytab"]
    ]
    String rules = 'RULE:[2:$1@$0](.*@LABS.TERADATA.COM)s/@.*//\n' +
            'RULE:[2:$1@$0](.*@OTHERREALM.COM)s/@.*//\nDEFAULT'
    def overwriteModeRows = sql "SHOW VARIABLES LIKE 'iceberg_partition_overwrite_mode'"
    String previousOverwriteMode = overwriteModeRows.isEmpty() ? null : overwriteModeRows[0][1].toString()
    Throwable failure = null
    try {
        if (previousOverwriteMode != null) {
            sql "SET iceberg_partition_overwrite_mode = 'dynamic'"
        }
        fixtures.each { fixture ->
            // Keep the SDK HadoopFileIO: DelegateFileIO would mask a manifest-worker authentication regression.
            sql """
                CREATE CATALOG `${fixture.catalog}` PROPERTIES (
                    "type" = "iceberg",
                    "iceberg.catalog.type" = "hms",
                    "warehouse" = "hdfs://${externalEnvIp}:${fixture.hdfsPort}/tmp/iceberg/${database}",
                    "hive.metastore.uris" = "thrift://${externalEnvIp}:${fixture.hmsPort}",
                    "hive.metastore.sasl.enabled" = "true",
                    "hive.metastore.kerberos.principal" = "hive/${fixture.host}@${fixture.realm}",
                    "fs.defaultFS" = "hdfs://${externalEnvIp}:${fixture.hdfsPort}",
                    "hadoop.security.authentication" = "kerberos",
                    "hadoop.kerberos.principal" = "hive/presto-master.docker.cluster@${fixture.realm}",
                    "hadoop.kerberos.keytab" = "/keytabs/${fixture.keytab}",
                    "hadoop.security.auth_to_local" = "${rules}",
                    "dfs.namenode.kerberos.principal" = "hdfs/${fixture.host}@${fixture.realm}",
                    "dfs.client.use.datanode.hostname" = "true",
                    "hadoop.security.token.service.use_ip" = "false",
                    "dfs.data.transfer.protection" = "authentication",
                    "meta.cache.iceberg.manifest.enable" = "true"
                )
            """
            sql "CREATE DATABASE `${fixture.catalog}`.`${database}`"
            sql """
                CREATE TABLE `${fixture.catalog}`.`${database}`.events (id INT, payload STRING)
                ENGINE = iceberg PROPERTIES ("write-format" = "parquet")
            """
        }
        def tableName = { fixture -> "`${fixture.catalog}`.`${database}`.events" }
        def checkRows = { fixture, expected ->
            sql "REFRESH TABLE ${tableName(fixture)}"
            def rows = sql "SELECT id, payload FROM ${tableName(fixture)} ORDER BY id"
            assertEquals(expected, rows.collect { row -> row.collect { value -> value.toString() } })
        }
        // Alternate realms on the same FE so a shared SDK worker must not retain the previous catalog's identity.
        fixtures.each { fixture -> sql "INSERT INTO ${tableName(fixture)} VALUES (1, 'first')" }
        fixtures.reverseEach { fixture -> sql "INSERT INTO ${tableName(fixture)} VALUES (2, 'second')" }
        fixtures.each { fixture -> checkRows(fixture, [["1", "first"], ["2", "second"]]) }
        fixtures.each { fixture ->
            sql "INSERT OVERWRITE TABLE ${tableName(fixture)} SELECT 3, 'replacement'"
            checkRows(fixture, [["3", "replacement"]])
            def snapshots = sql "SELECT count(*) FROM `${fixture.catalog}`.`${database}`.`events\$snapshots`"
            assertEquals(3L, snapshots[0][0] as long)
            assertFalse((sql "SELECT * FROM `${fixture.catalog}`.`${database}`.`events\$history`").isEmpty())
            assertFalse((sql "SELECT * FROM `${fixture.catalog}`.`${database}`.`events\$manifests`").isEmpty())
            sql "INSERT OVERWRITE TABLE ${tableName(fixture)} SELECT 4, 'empty' WHERE 1 = 0"
            checkRows(fixture, [])
            // Two new appends and REFRESH expose parallel reads during an empty dynamic overwrite.
            sql "INSERT INTO ${tableName(fixture)} VALUES (5, 'first-manifest')"
            sql "INSERT INTO ${tableName(fixture)} VALUES (6, 'second-manifest')"
            checkRows(fixture, [["5", "first-manifest"], ["6", "second-manifest"]])
            sql "REFRESH TABLE ${tableName(fixture)}"
            sql "INSERT OVERWRITE TABLE ${tableName(fixture)} SELECT 7, 'empty' WHERE 1 = 0"
            checkRows(fixture, [])
        }
    } catch (Throwable error) {
        failure = error
        throw error
    } finally {
        List<Throwable> cleanupErrors = []
        fixtures.reverseEach { fixture ->
            ["DROP TABLE IF EXISTS `${fixture.catalog}`.`${database}`.events",
             "DROP DATABASE IF EXISTS `${fixture.catalog}`.`${database}`",
             "DROP CATALOG IF EXISTS `${fixture.catalog}`"].each { statement ->
                try {
                    sql statement
                } catch (Throwable error) {
                    cleanupErrors.add(error)
                }
            }
        }
        if (previousOverwriteMode != null) {
            try {
                sql "SET iceberg_partition_overwrite_mode = '${previousOverwriteMode}'"
            } catch (Throwable error) {
                cleanupErrors.add(error)
            }
        }
        if (!cleanupErrors.isEmpty()) {
            if (failure != null) {
                cleanupErrors.each { failure.addSuppressed(it) }
            } else {
                cleanupErrors.tail().each { cleanupErrors[0].addSuppressed(it) }
                throw cleanupErrors[0]
            }
        }
    }
}
