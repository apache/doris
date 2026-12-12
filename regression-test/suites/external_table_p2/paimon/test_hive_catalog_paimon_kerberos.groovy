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
    if (!["enableKerberosTest", "enablePaimonTest"].every {
        "true".equalsIgnoreCase(context.config.otherConfigs.get(it)?.toString())
    }) {
        return
    }
    def host = context.config.otherConfigs.get("externalEnvIp")
    def keytabs = context.config.otherConfigs.get("kerberosKeytabDir") ?: "/keytabs"
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def catalog = "hms_paimon_krb_${suffix}"
    def legacy = "${catalog}_legacy"
    def user = "paimon_reader_${suffix}"
    def table = "${catalog}.hdfs_db.external_test_table"
    def snapshots = "${table}\$snapshots"
    def realm = "LABS.TERADATA.COM"
    def hive = "hive/presto-master.docker.cluster@${realm}"
    def reader = "presto-server/presto-master.docker.cluster@${realm}"
    def select = "SELECT a, b FROM ${table}"
    def checkRows = { query ->
        assertEquals([["11111111", "hdfs_db_test"]], sql(query).collect { row -> row.collect { it.toString() } })
    }
    def connection = """
            'type'='hms',
            'hive.metastore.uris'='thrift://${host}:9583',
            'hive.metastore.authentication.type'='kerberos',
            'hive.metastore.client.principal'='${hive}',
            'hive.metastore.client.keytab'='${keytabs}/hive-presto-master.keytab',
            'hive.metastore.service.principal'='hive/hadoop-master@${realm}',
            'fs.defaultFS'='hdfs://${host}:8520',
            'dfs.namenode.kerberos.principal'='hdfs/hadoop-master@${realm}',
            'dfs.client.use.datanode.hostname'='true',
            'dfs.data.transfer.protection'='authentication',
            'hadoop.security.token.service.use_ip'='false'"""
    try {
        sql """CREATE CATALOG ${catalog} PROPERTIES (${connection},
            'hdfs.authentication.type'='kerberos',
            'hdfs.authentication.kerberos.principal'='${reader}',
            'hdfs.authentication.kerberos.keytab'='${keytabs}/presto-server.keytab')"""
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
        checkRows("${select}@tag(first_snapshot)")
        checkRows("SELECT a, branch_payload FROM ${table}@branch(regression_branch)")
        assertEquals([["first_snapshot"]], sql("SELECT tag_name FROM ${table}\$tags"))
        assertEquals([["regression_branch"]], sql("SELECT branch_name FROM ${table}\$branches"))

        // A short-lived KDC fixture can exercise renewal in the same catalog runtime.
        def ticketLifetime = context.config.otherConfigs.get("paimonKerberosTicketLifetimeSeconds")
        if (ticketLifetime) {
            sleep((ticketLifetime.toLong() + 5) * 1000)
            checkRows(select)
            sql "REFRESH TABLE ${table}"
            checkRows(select)
        }

        sql "CREATE USER '${user}'@'%'"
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

        sql """CREATE CATALOG ${legacy} PROPERTIES (${connection},
            'hadoop.security.authentication'='kerberos',
            'hadoop.kerberos.principal'='${reader}',
            'hadoop.kerberos.keytab'='${keytabs}/presto-server.keytab')"""
        checkRows("SELECT a, b FROM ${legacy}.hdfs_db.external_test_table")
    } finally {
        try {
            sql "DROP USER IF EXISTS '${user}'@'%'"
        } finally {
            [legacy, catalog].each { sql "DROP CATALOG IF EXISTS ${it}" }
        }
    }
}
