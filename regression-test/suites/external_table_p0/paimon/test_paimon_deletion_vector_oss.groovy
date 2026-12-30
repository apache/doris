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

suite("test_paimon_deletion_vector_oss", "p2,external") {

    logger.info("start paimon test")
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }

    try {
        String catalog_name = "test_paimon_deletion_vector_oss"
        String ossAccessKey = requireConf("ossAccessKey")
        String ossSecretKey = requireConf("ossSecretKey")
        String ossEndpoint = requireConf("ossEndpoint")
        String ossRegion = requireConf("ossRegion").replaceFirst(/^oss-/, "")
        String bucket = requireConf("ossBucket")

        sql """drop catalog if exists ${catalog_name}"""
        sql """create catalog if not exists ${catalog_name} properties (
            "type" = "paimon",
            "paimon.catalog.type"="filesystem",
            "warehouse" = "oss://${bucket}/regression/paimon1",
            "oss.access_key"="${ossAccessKey}",
            "oss.secret_key"="${ossSecretKey}",
            "oss.endpoint"="${ossEndpoint}",
            "oss.region"="${ossRegion}"
        );"""

        sql """use `${catalog_name}`.`db1`"""

        checkPaimonDeletionVectorFixtures()

        def test_cases = { String force ->
            sql """ set force_jni_scanner=${force} """
            qt_1 """select count(*) from deletion_vector_orc;"""
            qt_2 """select count(*) from deletion_vector_parquet;"""
            qt_3 """select count(*) from deletion_vector_orc where id > 2;"""
            qt_4 """select count(*) from deletion_vector_parquet where id > 2;"""
            qt_5 """select * from deletion_vector_orc where id > 2 order by id;"""
            qt_6 """select * from deletion_vector_parquet where id > 2 order by id;"""
        }

        def test_explain_verbose = {
            explain {
                sql ("select /*+ SET_VAR(enable_external_table_batch_mode=false) */ * from deletion_vector_orc;")
                verbose (true)
                contains "deleteFileNum"
            }
        }

        test_cases("false")
        test_cases("true")
        test_explain_verbose()

    } finally {
        sql """set force_jni_scanner=false"""
    }

}
