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

import org.apache.doris.regression.suite.ClusterOptions

suite("test_cloud_variant_desc_rowset_schema", "cloud_p0,multi_cluster,docker") {
    def checkFields = { tag ->
        quickRunTest(tag, "DESC cloud_variant_desc_rowset_schema", true) { row -> row.take(1) }
    }
    def runScenario = { writer, reader ->
        assertNotEquals(writer, reader)
        sql "USE @${writer}"
        sql "SET describe_extend_variant_column = true"
        sql "SET debug_variant_enable_doc_mode = false"
        def variantV2Function = getFeConfig("enable_variant_v2").toBoolean() ? "parse_to_variant" : ""
        // V1 refuses a doc mode property on a column without doc mode
        def docMinRows = getFeConfig("enable_variant_v2").toBoolean() ? '"variant_doc_materialization_min_rows" = "0",' : ""
        sql "DROP TABLE IF EXISTS cloud_variant_desc_rowset_schema"

        def variantType = """VARIANT<PROPERTIES(
            "variant_enable_nested_group" = "false",
            ${docMinRows}
            "variant_max_subcolumns_count" = "8")>"""
        sql """
            CREATE TABLE cloud_variant_desc_rowset_schema (id INT, v ${variantType})
            DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "light_schema_change" = "true",
                        "disable_auto_compaction" = "true", "storage_format" = "V3")
        """
        sql """INSERT INTO cloud_variant_desc_rowset_schema VALUES (1, ${variantV2Function}('{"initial_key":1}'))"""

        // Warm the reader's tablet before changing its schema from the writer.
        sql "USE @${reader}"
        checkFields("warm_reader")
        sql "USE @${writer}"
        sql "ALTER TABLE cloud_variant_desc_rowset_schema ADD COLUMN extra ${variantType}"
        sql """
            INSERT INTO cloud_variant_desc_rowset_schema
            VALUES (2, ${variantV2Function}('{}'), ${variantV2Function}('{"old_key":7}'))
        """
        sql "USE @${reader}"
        checkFields("after_add")

        // Keep v so all the checks below still use extended DESC. The rowsets
        // containing extra.old_key remain in the snapshot throughout these DDLs.
        sql "USE @${writer}"
        sql "ALTER TABLE cloud_variant_desc_rowset_schema DROP COLUMN extra"
        sql "USE @${reader}"
        checkFields("after_drop")

        sql "USE @${writer}"
        sql "ALTER TABLE cloud_variant_desc_rowset_schema ADD COLUMN extra ${variantType}"
        sql "USE @${reader}"
        checkFields("after_readd")

        sql "USE @${writer}"
        sql """
            INSERT INTO cloud_variant_desc_rowset_schema
            VALUES (3, ${variantV2Function}('{}'), ${variantV2Function}('{"new_key":8}'))
        """
        sql "USE @${reader}"
        checkFields("after_readd_write")
    }

    // An existing isolated Cloud cluster can supply the two compute groups.
    def groups = context.config.otherConfigs.getProperty("variantDescComputeGroups")
    if (groups) {
        def names = groups.tokenize(",")
        assertEquals(2, names.size())
        runScenario(names[0], names[1])
    } else {
        def options = new ClusterOptions()
        options.cloudMode = true
        options.setFeNum(1)
        options.setBeNum(1)
        docker(options) {
            cluster.addBackend(1, "desc_reader")
            runScenario("compute_cluster", "desc_reader")
        }
    }
}
