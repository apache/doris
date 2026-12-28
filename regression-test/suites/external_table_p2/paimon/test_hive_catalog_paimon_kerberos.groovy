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

suite("test_hive_catalog_paimon_kerberos", "p2,external,paimon,kerberos") {
    if (!"true".equalsIgnoreCase(getConf("enableKerberosTest")) ||
            !"true".equalsIgnoreCase(getConf("enablePaimonTest"))) {
        return
    }
    def host = requireConf("externalEnvIp")
    def hmsPort = requireConf("kerberosPrimaryHmsPort")
    def hdfs = "hdfs://${host}:${requireConf('kerberosPrimaryHdfsPort')}"
    def keytabs = requireConf("kerberosPrimaryKeytabDir")
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def writer = "ph_krb_writer_${suffix}"
    def db = "paimon_krb_${suffix}"
    def catalog = "hms_paimon_krb_${suffix}"
    def legacy = "${catalog}_legacy"
    def user = "paimon_reader_${suffix}"
    def writerTable = "${writer}.${db}.external_test_table"
    def table = "${catalog}.${db}.external_test_table"
    def snapshots = "${table}\$snapshots"
    def realm = "LABS.TERADATA.COM"
    def hive = "hive/presto-master.docker.cluster@${realm}"
    def reader = "presto-server/presto-master.docker.cluster@${realm}"
    def select = "SELECT a, b FROM ${table}"
    def checkRows = { query ->
        assertEquals([["11111111", "hdfs_db_test"]], sql(query).collect { row -> row.collect { it.toString() } })
    }
    def rules = 'RULE:[2:$1@$0](.*@' + realm.replace('.', '[.]') + ')s/@.*//\nDEFAULT'
    def connection = """
            'hive.metastore.uris'='thrift://${host}:${hmsPort}',
            'hive.metastore.authentication.type'='kerberos',
            'hive.metastore.client.principal'='${hive}',
            'hive.metastore.client.keytab'='${keytabs}/hive-presto-master.keytab',
            'hive.metastore.service.principal'='hive/hadoop-master@${realm}',
            'hadoop.security.auth_to_local'='${rules}',
            'fs.defaultFS'='${hdfs}',
            'dfs.namenode.kerberos.principal'='hdfs/hadoop-master@${realm}',
            'dfs.client.use.datanode.hostname'='true',
            'dfs.data.transfer.protection'='authentication',
            'hadoop.security.token.service.use_ip'='false'"""
    withPaimonFixtures { onCleanup ->
        // The Hive catalog is read-only for Paimon tables on 4.2.
        sql """CREATE CATALOG ${writer} PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', ${connection},
            'warehouse'='${hdfs}/user/hive/warehouse/',
            'hdfs.authentication.type'='kerberos',
            'hdfs.authentication.kerberos.principal'='${hive}',
            'hdfs.authentication.kerberos.keytab'='${keytabs}/hive-presto-master.keytab')"""
        onCleanup "DROP CATALOG ${writer}"
        sql "CREATE DATABASE ${writer}.${db}"
        onCleanup "DROP DATABASE IF EXISTS ${writer}.${db}"
        sql """CREATE TABLE ${writerTable} (a INT, b STRING) ENGINE=paimon
            PROPERTIES ('bucket'='-1', 'file.format'='parquet')"""
        onCleanup "DROP TABLE IF EXISTS ${writerTable}"
        sql "INSERT INTO ${writerTable} VALUES (11111111, 'hdfs_db_test')"

        // Use separate HMS and HDFS identities when reading the same table.
        sql """CREATE CATALOG ${catalog} PROPERTIES ('type'='hms', ${connection},
            'hdfs.authentication.type'='kerberos',
            'hdfs.authentication.kerberos.principal'='${reader}',
            'hdfs.authentication.kerberos.keytab'='${keytabs}/presto-server.keytab')"""
        onCleanup "DROP CATALOG ${catalog}"
        ["force_jni_scanner", "enable_paimon_rust_reader"].each { setting ->
            def value = sql("SELECT @@${setting}")[0][0]
            onCleanup "SET ${setting}=${value}"
        }
        sql "SET enable_paimon_rust_reader=false"
        [false, true].each { forceJni ->
            sql "SET force_jni_scanner=${forceJni}"
            explain {
                verbose true
                sql select
                contains(forceJni ? "paimonNativeReadSplits=0/1" : "paimonNativeReadSplits=1/1")
            }
            checkRows(select)
        }
        checkRows("${select} FOR VERSION AS OF 1")
        assertEquals([[1L]], sql("SELECT MAX(snapshot_id) FROM ${snapshots}"))

        // A short-lived KDC fixture can exercise renewal in the same catalog runtime.
        def ticketLifetime = getConf("paimonKerberosTicketLifetimeSeconds")
        if (ticketLifetime) {
            sleep((ticketLifetime.toLong() + 5) * 1000)
            checkRows(select)
            sql "REFRESH TABLE ${table}"
            checkRows(select)
        }

        sql "CREATE USER '${user}'@'%'"
        onCleanup "DROP USER IF EXISTS '${user}'@'%'"
        // The regression JDBC URL selects the internal regression database at connection time.
        sql "GRANT SELECT_PRIV ON internal.regression_test.* TO '${user}'@'%'"
        connect(user, "", context.config.jdbcUrl) {
            [table, snapshots].each { name ->
                test {
                    sql "SELECT * FROM ${name}"
                    exception "denied"
                }
            }
        }
        sql "GRANT SELECT_PRIV ON ${table} TO '${user}'@'%'"
        connect(user, "", context.config.jdbcUrl) {
            assertEquals(1, sql(select).size())
            assertEquals([[1L]], sql("SELECT MAX(snapshot_id) FROM ${snapshots}"))
        }

        // Planning reads the Paimon schema on FE, before a BE can open a data file.
        sql """ALTER CATALOG ${catalog} SET PROPERTIES ('hdfs.authentication.kerberos.principal'='${hive}')"""
        sql "REFRESH TABLE ${table}"
        test {
            sql "EXPLAIN ${select}"
            exception "failed to load paimon table"
        }
        sql """ALTER CATALOG ${catalog} SET PROPERTIES (
            'hdfs.authentication.kerberos.principal'='${hive}',
            'hdfs.authentication.kerberos.keytab'='${keytabs}/hive-presto-master.keytab')"""
        sql "REFRESH TABLE ${table}"
        checkRows(select)

        sql """ALTER CATALOG ${catalog} SET PROPERTIES ('hive.metastore.client.keytab'='${keytabs}/presto-server.keytab')"""
        test {
            sql "SELECT * FROM ${table}"
            exception "does not exist"
        }
        sql """ALTER CATALOG ${catalog} SET PROPERTIES ('hive.metastore.client.keytab'='${keytabs}/hive-presto-master.keytab')"""
        sql "REFRESH CATALOG ${catalog}"
        checkRows(select)

        sql """CREATE CATALOG ${legacy} PROPERTIES ('type'='hms', ${connection},
            'hadoop.security.authentication'='kerberos',
            'hadoop.kerberos.principal'='${reader}',
            'hadoop.kerberos.keytab'='${keytabs}/presto-server.keytab')"""
        onCleanup "DROP CATALOG ${legacy}"
        checkRows("SELECT a, b FROM ${legacy}.${db}.external_test_table")
    }
}
