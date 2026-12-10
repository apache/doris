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

suite("test_max_compute_in_predicate_pushdown", "p2,external,maxcompute,external_remote,external_remote_maxcompute") {
    String enabled = context.config.otherConfigs.get("enableMaxComputeTest")
    if (enabled != null && enabled.equalsIgnoreCase("true")) {
        String endpoint = requireConf("mcEndpoint")
        String ak = requireConf("mcAccessKey")
        String sk = requireConf("mcSecretKey")
        String writeProject = requireConf("mcWriteProject")
        String runId = UUID.randomUUID().toString().replace("-", "")
        String mcCatalogName = "mc_in_predicate_catalog_${runId}"
        String db = "mc_in_predicate_${runId}"

        sql """
            create catalog if not exists ${mcCatalogName} properties (
                "type" = "max_compute",
                "mc.default.project" = "${writeProject}",
                "mc.access_key" = "${ak}",
                "mc.secret_key" = "${sk}",
                "mc.endpoint" = "${endpoint}",
                "mc.quota" = "${requireConf("mcStorageQuota")}",
                "mc.enable.namespace.schema" = "true"
            );
        """

        try {
            sql """SWITCH ${mcCatalogName}"""
            sql """CREATE DATABASE ${db}"""
            retry(10, 1000) { sql """USE ${db}""" }
            sql """CREATE TABLE mc_in_predicate (id INT, string_col STRING)"""
            sql """INSERT INTO mc_in_predicate VALUES
                (1, 'str'), (2, 'string_value'), (3, 'str'), (4, 'string_value')"""

            def pushdownInSingle = sql """
                select id, string_col from mc_in_predicate
                where string_col in ("str")
                order by id
            """
            def localInSingle = sql """
                select id, string_col from mc_in_predicate
                where concat(string_col, "") in ("str")
                order by id
            """
            assertEquals(localInSingle, pushdownInSingle)

            def pushdownNotInSingle = sql """
                select id, string_col from mc_in_predicate
                where string_col not in ("str")
                order by id
            """
            def localNotInSingle = sql """
                select id, string_col from mc_in_predicate
                where concat(string_col, "") not in ("str")
                order by id
            """
            assertEquals(localNotInSingle, pushdownNotInSingle)

            order_qt_in_single """
                select id, string_col from mc_in_predicate
                where string_col in ("str")
                order by id
            """

            order_qt_in_multi """
                select id, string_col from mc_in_predicate
                where string_col in ("str", "string_value")
                order by id
            """

            order_qt_not_in_single """
                select id, string_col from mc_in_predicate
                where string_col not in ("str")
                order by id
            """

            order_qt_not_in_multi """
                select id, string_col from mc_in_predicate
                where string_col not in ("str", "string_value")
                order by id
            """

            order_qt_in_non_pushdown """
                select id, string_col from mc_in_predicate
                where concat(string_col, "") in ("str")
                order by id
            """

            order_qt_not_in_non_pushdown """
                select id, string_col from mc_in_predicate
                where concat(string_col, "") not in ("str")
                order by id
            """
        } finally {
            try {
                sql """DROP DATABASE IF EXISTS ${mcCatalogName}.${db} FORCE"""
            } finally {
                sql """DROP CATALOG IF EXISTS ${mcCatalogName}"""
            }
        }
    }
}
