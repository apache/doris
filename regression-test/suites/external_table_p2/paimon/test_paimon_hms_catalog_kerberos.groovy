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

suite("test_paimon_hms_catalog_kerberos", "p2,external") {
    if (!"true".equalsIgnoreCase(getConf("enablePaimonTest"))) {
        logger.info("Paimon HMS Kerberos is disabled by enablePaimonTest")
        return
    }
    String runId = UUID.randomUUID().toString().replace("-", "")
    String extHiveHmsHost = requireConf("externalEnvIp")
    String hmsPort = requireConf("kerberosPrimaryHmsPort")
    String hdfsPort = requireConf("kerberosPrimaryHdfsPort")
    String keytabDir = requireConf("kerberosPrimaryKeytabDir")
    String hdfsWarehouseProperties = """
        'warehouse' = 'hdfs://${extHiveHmsHost}:${hdfsPort}/user/hive/warehouse/',
    """

    String hdfs_kerberos_properties = """
                "fs.defaultFS" = "hdfs://${extHiveHmsHost}:${hdfsPort}",
                "dfs.namenode.kerberos.principal" = "hdfs/hadoop-master@LABS.TERADATA.COM",
                "dfs.client.use.datanode.hostname" = "true",
                "dfs.data.transfer.protection" = "authentication",
                "hadoop.security.token.service.use_ip" = "false",
                "hadoop.security.authentication" = "kerberos",
                "hadoop.kerberos.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hadoop.kerberos.keytab" = "${keytabDir}/hive-presto-master.keytab"
    """

    String hdfs_new_kerberos_properties = """
                "fs.defaultFS" = "hdfs://${extHiveHmsHost}:${hdfsPort}",
                "dfs.namenode.kerberos.principal" = "hdfs/hadoop-master@LABS.TERADATA.COM",
                "dfs.client.use.datanode.hostname" = "true",
                "dfs.data.transfer.protection" = "authentication",
                "hadoop.security.token.service.use_ip" = "false",
                "hdfs.authentication.type" = "kerberos",
                "hdfs.authentication.kerberos.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hdfs.authentication.kerberos.keytab" = "${keytabDir}/hive-presto-master.keytab"
    """
    String hms_kerberos_new_prop = """
                "hive.metastore.uris" = "thrift://${extHiveHmsHost}:${hmsPort}",
                "hive.metastore.client.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hive.metastore.client.keytab" = "${keytabDir}/hive-presto-master.keytab",
                "hive.metastore.service.principal" = "hive/hadoop-master@LABS.TERADATA.COM",
                "hive.metastore.authentication.type"="kerberos",
                "hadoop.security.auth_to_local" = "RULE:[2:\\\$1@\\\$0](.*@LABS.TERADATA.COM)s/@.*//
                                   RULE:[2:\\\$1@\\\$0](.*@OTHERLABS.TERADATA.COM)s/@.*//
                                   RULE:[2:\\\$1@\\\$0](.*@OTHERREALM.COM)s/@.*//
                                   DEFAULT",
     """


    String paimonType = """
        'type'='paimon',
        'paimon.catalog.type'='hms',
    """

    String dbName = "paimon_hms_kerberos_${runId}"
    String writer = "ph_kerberos_writer_${runId}"
    sql """
        CREATE CATALOG ${writer} PROPERTIES (
            ${paimonType + hdfsWarehouseProperties + hms_kerberos_new_prop + hdfs_new_kerberos_properties}
        )
    """
    try {
        sql "CREATE DATABASE ${writer}.${dbName}"
        sql """
            CREATE TABLE ${writer}.${dbName}.external_test_table (a INT, b STRING)
            ENGINE=paimon PROPERTIES ("bucket" = "-1")
        """
        sql "INSERT INTO ${writer}.${dbName}.external_test_table VALUES (11111111, 'hdfs_db_test')"
    } finally {
        sql "DROP CATALOG ${writer}"
    }

    ["", "support_"].each { support ->
        String fsSupport = support ? "'fs.hdfs.support' = 'true'," : ""
        String catalog = paimonType + fsSupport + hdfsWarehouseProperties + hms_kerberos_new_prop
        checkPaimonHmsReaders("ph_${support}hdfs_kerberos_${runId}",
                catalog + hdfs_kerberos_properties, dbName, "${support}hdfs_kerberos")
        checkPaimonHmsReaders("ph_${support}hdfs_new_kerberos_${runId}",
                catalog + hdfs_new_kerberos_properties, dbName, "${support}hdfs_new_kerberos")
    }
}
