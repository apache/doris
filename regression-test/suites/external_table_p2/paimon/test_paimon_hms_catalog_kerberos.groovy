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

suite("test_paimon_hms_catalog_kerberos", "p2,external,paimon,new_catalog_property") {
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
    Map<String, Map> readers = [:]
    ["", "support_"].each { support ->
        String fsSupport = support ? "'fs.hdfs.support' = 'true'," : ""
        [hdfs_kerberos: hdfs_kerberos_properties, hdfs_new_kerberos: hdfs_new_kerberos_properties].each { tag, auth ->
            String common = fsSupport + hms_kerberos_new_prop + auth
            readers["${support}${tag}".toString()] = [paimon: paimonType + hdfsWarehouseProperties + common, hive: common]
        }
    }
    checkPaimonHmsFixture("ph_kerberos_writer_${runId}",
            paimonType + hdfsWarehouseProperties + hms_kerberos_new_prop + hdfs_new_kerberos_properties,
            dbName, runId, 1, "hdfs_db_test", readers, true)
}
