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

// The audit log masks the properties of a table-valued function wherever a statement reads one. numbers() keeps
// the suite free of external storage: it ignores the properties it does not know, so it can carry a credential.
suite("test_audit_log_tvf_masking", "p0,nonConcurrent") {
    // A low-entropy placeholder, as in test_external_catalog_credential_masking
    String secret = "tvfmaskingsecretvalue"
    def tvf = { String name, int number = 3 ->
        "numbers('number' = '${number}', 's3.secret_key' = '${secret}', 'case' = 'audit_tvf_masking_${name}')"
    }
    // A CTAS gets the olap engine while it runs; before this fix only its failures were masked
    def statements = [
        "CREATE TABLE audit_tvf_ctas PROPERTIES ('replication_num' = '1') AS SELECT * FROM ${tvf('ctas')}",
        "CREATE TABLE audit_tvf_ctas_cte PROPERTIES ('replication_num' = '1') AS "
                + "WITH c AS (SELECT * FROM ${tvf('ctas_cte')}) SELECT * FROM c",
        "INSERT INTO audit_tvf_dst WITH c AS (SELECT * FROM ${tvf('insert_cte')}) SELECT * FROM c",
        "WITH c AS (SELECT * FROM ${tvf('leading_cte')}) INSERT INTO audit_tvf_dst SELECT * FROM c",
        "INSERT INTO audit_tvf_dst SELECT number FROM audit_tvf_dst "
                + "WHERE number IN (SELECT number FROM ${tvf('insert_subquery')})",
        "SELECT count(*) FROM audit_tvf_dst WHERE number IN (SELECT number FROM ${tvf('select_subquery')})",
        "UPDATE audit_tvf_uniq SET v = s.number FROM ${tvf('update_from')} s WHERE audit_tvf_uniq.k = s.number",
        "UPDATE audit_tvf_uniq SET v = (SELECT max(number) FROM ${tvf('update_subquery')}) WHERE k = 2",
        "DELETE FROM audit_tvf_uniq USING ${tvf('delete_using', 1)} s WHERE audit_tvf_uniq.k = s.number",
        "DELETE FROM audit_tvf_uniq WHERE k IN (SELECT number + 10 FROM ${tvf('delete_subquery', 1)})",
        "MERGE INTO audit_tvf_uniq t USING ${tvf('merge', 2)} s ON t.k = s.number WHEN MATCHED THEN DELETE",
        // A running EXPLAIN is audited with the plan it explains
        "EXPLAIN INSERT INTO audit_tvf_dst SELECT * FROM ${tvf('explain_insert')}",
        "EXPLAIN UPDATE audit_tvf_uniq SET v = s.number FROM ${tvf('explain_update')} s "
                + "WHERE audit_tvf_uniq.k = s.number"
    ]

    setGlobalVarTemporary([enable_audit_plugin: true], {
        sql "DROP TABLE IF EXISTS audit_tvf_ctas"
        sql "DROP TABLE IF EXISTS audit_tvf_ctas_cte"
        sql "DROP TABLE IF EXISTS audit_tvf_dst"
        sql "DROP TABLE IF EXISTS audit_tvf_uniq"
        sql """
            CREATE TABLE audit_tvf_dst (number BIGINT) DUPLICATE KEY(number)
            DISTRIBUTED BY HASH(number) BUCKETS 1 PROPERTIES ('replication_num' = '1')
        """
        sql """
            CREATE TABLE audit_tvf_uniq (k BIGINT, v BIGINT) UNIQUE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true')
        """
        sql "INSERT INTO audit_tvf_uniq VALUES (0, 10), (1, 11), (2, 12)"
        sql "truncate table __internal_schema.audit_log"

        statements.each { statement -> sql statement }

        // The statements that read the audit log hold the marker too; they are left out by the table they read
        String audited = """
            select stmt from __internal_schema.audit_log
            where stmt like '%audit_tvf_masking_%' and stmt not like '%__internal_schema%'
        """
        int retry = 60
        sql """call flush_audit_log()"""
        while (sql("select count(*) from (${audited}) t")[0][0] < statements.size()) {
            if (retry-- < 0) {
                throw new RuntimeException("the audit log has not recorded all ${statements.size()} statements")
            }
            sleep(1000)
            sql """call flush_audit_log()"""
        }
        order_qt_masked_statements(audited)
    })
}
