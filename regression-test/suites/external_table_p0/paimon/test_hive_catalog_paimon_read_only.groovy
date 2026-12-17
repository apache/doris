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

suite("test_hive_catalog_paimon_read_only", "p0,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    def host = context.config.otherConfigs.get("externalEnvIp")
    def hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    def fs = "hdfs://${host}:${context.config.otherConfigs.get('hive3HdfsPort')}"
    def connection = "'hive.metastore.uris'='thrift://${host}:${hmsPort}', 'fs.defaultFS'='${fs}'"
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def mixed = "ro_hive_${suffix}"
    def dedicated = "ro_paimon_${suffix}"
    def db = "ro_db_${suffix}"
    def readDb = "${mixed}.${db}"
    def writeDb = "${dedicated}.${db}"
    def target = "${readDb}.events"
    def source = "${writeDb}.events"
    def sibling = "${readDb}.a_hive"
    def copy = "${readDb}.hive_copy"
    def reject = { operation, table, statement ->
        test {
            sql statement
            exception "Cannot execute ${operation} on '${table}'. Paimon tables are read-only in a Hive catalog. Use a Paimon catalog"
        }
    }
    def state = {
        [
            sql("DESC ${source}"),
            sql("SELECT * FROM ${source} ORDER BY id"),
            sql("SELECT snapshot_id, schema_id FROM ${source}\$snapshots ORDER BY snapshot_id"),
            sql("SHOW PARTITIONS FROM ${source}"),
            sql("SELECT tag_name FROM ${source}\$tags ORDER BY tag_name"),
            sql("SELECT branch_name FROM ${source}\$branches ORDER BY branch_name"),
            sql("SELECT * FROM ${source}\$options ORDER BY 1")
        ]
    }
    boolean created = false
    try {
        sql """CREATE CATALOG ${dedicated} PROPERTIES ('type'='paimon', 'paimon.catalog.type'='hms',
               'warehouse'='${fs}/user/hive/warehouse', ${connection})"""
        sql "CREATE CATALOG ${mixed} PROPERTIES ('type'='hms', ${connection})"
        sql "CREATE DATABASE ${writeDb}"
        created = true
        sql """CREATE TABLE ${source} (id INT NOT NULL, payload STRING, region STRING NOT NULL)
               ENGINE=paimon PARTITION BY (region) () PROPERTIES ('primary-key'='region,id', 'bucket'='1')"""
        sql "INSERT INTO ${source} VALUES (1,'first','east'), (2,'second','west')"
        sql "CREATE TABLE ${sibling} (id INT) ENGINE=hive PROPERTIES ('file_format'='parquet')"
        // The same Paimon relation is legal on the read side of an INSERT.
        sql "INSERT INTO ${sibling} SELECT id FROM ${target}"
        def expected = sql("SELECT id FROM ${source} ORDER BY id")
        assertEquals(expected, sql("SELECT id FROM ${sibling} ORDER BY id"))
        sql "CREATE TABLE ${copy} ENGINE=hive AS SELECT payload FROM ${target}"
        assertEquals(sql("SELECT payload FROM ${source} ORDER BY payload"),
                sql("SELECT payload FROM ${copy} ORDER BY payload"))
        // This is a Doris-only policy. It must not be mistaken for a change to Paimon metadata.
        sql "ALTER TABLE ${target} SET ('auto_analyze_policy'='disable')"
        sql "ALTER TABLE ${target} SET ('auto_analyze_policy'='base_on_catalog')"
        def before = state()
        def tables = sql("SHOW TABLES FROM ${readDb}").sort()

        def writes = [
            "INSERT INTO": "INSERT INTO ${target} SELECT * FROM ${source}",
            "INSERT OVERWRITE": "INSERT OVERWRITE TABLE ${target} SELECT * FROM ${source}",
            "DELETE": "DELETE FROM ${target} WHERE id=1",
            "UPDATE": "UPDATE ${target} SET payload='blocked' WHERE id=1",
            "MERGE INTO": """MERGE INTO ${target} t USING ${sibling} s ON t.id=s.id
                    WHEN MATCHED THEN UPDATE SET payload='blocked'"""
        ]
        writes.each { operation, statement ->
            reject(operation, target, statement)
            reject(operation, target, "EXPLAIN ${statement}")
        }
        reject("INSERT INTO", target, "INSERT INTO ${target} VALUES (3,'blocked','north')")
        reject("DELETE", target, "DELETE FROM ${target} WHERE 1=0")
        reject("DELETE", target, "DELETE FROM ${target} t USING ${sibling} s WHERE t.id=s.id")
        reject("CREATE TABLE", "${readDb}.blocked_create",
                "CREATE TABLE ${readDb}.blocked_create (id INT) ENGINE=paimon")
        reject("CREATE TABLE AS SELECT", "${readDb}.blocked_ctas",
                "CREATE TABLE ${readDb}.blocked_ctas ENGINE=paimon AS SELECT id FROM ${target}")

        ["ADD COLUMN extra INT NULL", "DROP COLUMN payload", "RENAME COLUMN payload new_payload",
         "MODIFY COLUMN payload VARCHAR(64)", "SET ('bucket'='2')", "RENAME renamed_events",
         "ADD PARTITION p_new VALUES IN ('north')", "DROP PARTITION `region=east`",
         "CREATE TAG test_tag", "DROP TAG test_tag", "CREATE BRANCH test_branch", "DROP BRANCH test_branch"
        ].each { clause ->
            reject("ALTER TABLE", target, "ALTER TABLE ${target} ${clause}")
        }
        reject("TRUNCATE TABLE PARTITION", target, "TRUNCATE TABLE ${target} PARTITION (`region=east`)")
        reject("TRUNCATE TABLE", target, "TRUNCATE TABLE ${target}")
        reject("DROP TABLE", target, "DROP TABLE ${target}")
        reject("DROP DATABASE FORCE", target, "DROP DATABASE ${readDb} FORCE")

        sql "REFRESH DATABASE ${readDb}"
        sql "REFRESH TABLE ${source}"
        assertEquals(tables, sql("SHOW TABLES FROM ${readDb}").sort())
        assertEquals(before, state())
        assertEquals(expected, sql("SELECT id FROM ${sibling} ORDER BY id"))
        assertEquals(expected, sql("SELECT id FROM ${target} ORDER BY id"))
    } finally {
        try {
            if (created) {
                sql "DROP TABLE IF EXISTS ${copy}"
                sql "DROP TABLE IF EXISTS ${sibling}"
                sql "DROP TABLE IF EXISTS ${source}"
                sql "DROP DATABASE IF EXISTS ${writeDb}"
            }
        } finally {
            [mixed, dedicated].each { sql "DROP CATALOG IF EXISTS ${it}" }
        }
    }
}
