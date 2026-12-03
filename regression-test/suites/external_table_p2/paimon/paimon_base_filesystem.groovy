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

suite("paimon_base_filesystem", "p2,external") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")

    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        return
    }

    try {
        String catalog_obs = "paimon_base_filesystem_paimon_obs"
        String catalog_oss = "paimon_base_filesystem_paimon_oss"
        String catalog_cos = "paimon_base_filesystem_paimon_cos"
        String catalog_cosn = "paimon_base_filesystem_paimon_cosn"
        String aliYunAk = context.config.otherConfigs.get("aliYunAk")
        String aliYunSk = context.config.otherConfigs.get("aliYunSk")
        String aliYunEndpoint = context.config.otherConfigs.get("aliYunEndpoint")
        String bucket = context.config.otherConfigs.get("aliYunBucket")
        String hwYunAk = context.config.otherConfigs.get("hwYunAk")
        String hwYunSk = context.config.otherConfigs.get("hwYunSk")
        String obsBucket = context.config.otherConfigs.get("paimonObsBucket") ?: "doris-build"
        String obsEndpoint = context.config.otherConfigs.get("paimonObsEndpoint") ?: "obs.cn-north-4.myhuaweicloud.com"
        String obsRegion = context.config.otherConfigs.get("paimonObsRegion") ?: "cn-north-4"
        String txYunAk = context.config.otherConfigs.get("txYunAk")
        String txYunSk = context.config.otherConfigs.get("txYunSk")
        String cosBucket = context.config.otherConfigs.get("paimonCosBucket") ?: "sdb-qa-datalake-test-1308700295"
        String cosEndpoint = context.config.otherConfigs.get("paimonCosEndpoint") ?: "cos.ap-beijing.myqcloud.com"
        String cosRegion = context.config.otherConfigs.get("paimonCosRegion") ?: "ap-beijing"

        def obs = """select * from ${catalog_obs}.db1.all_table order by c1 limit 1;"""
        def oss = """select * from ${catalog_oss}.db1.all_table order by c1 limit 1;"""
        def cos = """select * from ${catalog_cos}.db1.all_table order by c1 limit 1;"""
        def cosn = """select * from ${catalog_cosn}.db1.all_table order by c1 limit 1;"""

        sql """drop catalog if exists ${catalog_obs};"""
        sql """drop catalog if exists ${catalog_oss};"""
        sql """drop catalog if exists ${catalog_cos};"""
        sql """drop catalog if exists ${catalog_cosn};"""

        sql """
            create catalog if not exists ${catalog_cos} properties (
                "type" = "paimon",
                "paimon.catalog.type"="filesystem",
                "warehouse" = "s3://${cosBucket}/regression/paimon1",
                "s3.access_key" = "${txYunAk}",
                "s3.secret_key" = "${txYunSk}",
                "s3.endpoint" = "${cosEndpoint}",
                "s3.region" = "${cosRegion}"
            );
        """
        sql """
            create catalog if not exists ${catalog_cosn} properties (
                "type" = "paimon",
                "paimon.catalog.type"="filesystem",
                "warehouse" = "cosn://${cosBucket}/regression/paimon1",
                "cos.access_key" = "${txYunAk}",
                "cos.secret_key" = "${txYunSk}",
                "cos.endpoint" = "${cosEndpoint}",
                "cos.region" = "${cosRegion}"
            );
        """
        sql """
            create catalog if not exists ${catalog_oss} properties (
                "type" = "paimon",
                "paimon.catalog.type"="filesystem",
                "warehouse" = "oss://${bucket}/regression/paimon1",
                "oss.access_key"="${aliYunAk}",
                "oss.secret_key"="${aliYunSk}",
                "oss.endpoint"="${aliYunEndpoint}"
            );
        """
        sql """
            create catalog if not exists ${catalog_obs} properties (
                "type" = "paimon",
                "paimon.catalog.type"="filesystem",
                "warehouse" = "obs://${obsBucket}/regression/paimon1",
                "obs.access_key"="${hwYunAk}",
                "obs.secret_key"="${hwYunSk}",
                "obs.endpoint"="${obsEndpoint}",
                "obs.region"="${obsRegion}"
            );
        """
        logger.info("catalog " + catalog_obs + " created")
        logger.info("catalog " + catalog_oss + " created")
        logger.info("catalog " + catalog_cos + " created")
        logger.info("catalog " + catalog_cosn + " created")

        sql """ switch ${catalog_oss} """
        sql """ show databases """
        sql """ use ${catalog_oss}.db1 """
        // sql """ show tables """
        // 3.1 new features
        // batch incremental
        sql """SELECT * FROM all_table @incr('startTimestamp'='876488912')"""
        // time travel
        sql """SELECT * FROM all_table FOR VERSION AS OF 1;"""
        // branch/tag
        // TODO(zgx): add branch/tag
        // system table
        sql """SELECT * FROM all_table\$snapshots;"""

        sql """ switch ${catalog_obs} """
        // OBS cross-region (HK -> Beijing cn-north-4) network may be unstable, retry data access
        retry(5, 3000) {
            sql """ show databases """
            sql """ use ${catalog_obs}.db1 """
            // sql """ show tables """
            // batch incremental
            sql """SELECT * FROM all_table @incr('startTimestamp'='876488912')"""
            // time travel
            sql """SELECT * FROM all_table FOR VERSION AS OF 1;"""
            // branch/tag
            // TODO(zgx): add branch/tag
            // system table
            sql """SELECT * FROM all_table\$snapshots;"""
        }

        sql """ switch ${catalog_cos} """
        sql """ show databases """
        sql """ use ${catalog_cos}.db1 """
        // sql """ show tables """
        // batch incremental
        sql """SELECT * FROM all_table @incr('startTimestamp'='876488912')"""
        // time travel
        sql """SELECT * FROM all_table FOR VERSION AS OF 1;"""
        // branch/tag
        // TODO(zgx): add branch/tag
        // system table
        sql """SELECT * FROM all_table\$snapshots;"""

        sql """ switch ${catalog_cosn} """
        sql """ show databases """
        sql """ use ${catalog_cosn}.db1 """
        // sql """ show tables """
        // batch incremental
        sql """SELECT * FROM all_table @incr('startTimestamp'='876488912')"""
        // time travel
        sql """SELECT * FROM all_table FOR VERSION AS OF 1;"""
        // branch/tag
        // TODO(zgx): add branch/tag
        // system table
        sql """SELECT * FROM all_table\$snapshots;"""


        sql """set force_jni_scanner=false"""
        qt_oss oss
        retry(5, 3000) { qt_obs obs }
        qt_cos cos
        qt_cosn cosn

        sql """set force_jni_scanner=true"""
        qt_oss oss
        retry(5, 3000) { qt_obs obs }
        qt_cos cos
        qt_cosn cosn

    } finally {
        sql """set force_jni_scanner=false"""
    }
}

