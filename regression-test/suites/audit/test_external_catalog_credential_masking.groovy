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

suite("test_external_catalog_credential_masking", "p0,nonConcurrent") {
    String credentialCatalog = "audit_iceberg_credential_masking"
    String tokenCatalog = "audit_iceberg_token_masking"
    String icebergJdbcCatalog = "audit_iceberg_jdbc_credential_masking"
    String paimonJdbcCatalog = "audit_paimon_jdbc_credential_masking"
    def catalogs = [credentialCatalog, tokenCatalog, icebergJdbcCatalog, paimonJdbcCatalog]
    // Low-entropy placeholders keep this negative masking test distinct from real credentials.
    String accessKey = "aaaaaaaaaaaaaaaaaaaa"
    String secretKey = "bbbbbbbbbbbbbbbbbbbb"
    String oauthCredential = "cccccccccccccccccccc"
    String oauthToken = "dddddddddddddddddddd"

    def waitForAuditStatement = { String catalogName, String operation = "create" ->
        String query = """
            select stmt
            from __internal_schema.audit_log
            where stmt_type = 'OTHER'
              and lower(stmt) like '%${operation} catalog ${catalogName}%'
            order by time asc
            limit 1
        """
        int retry = 60
        def rows = sql query
        while (rows.isEmpty()) {
            if (retry-- < 0) {
                throw new RuntimeException("${operation} audit statement for ${catalogName} was not found")
            }
            sleep(1000)
            sql """call flush_audit_log()"""
            rows = sql query
        }
        return rows[0][0].toString()
    }

    def propertyAssignments = { Map<String, String> properties ->
        properties.collect { key, value -> "'${key}' = '${value}'" }.join(", ")
    }
    def assertMaskedProperties = { String text, Map<String, String> credentials ->
        credentials.each { key, value ->
            assertFalse(text.contains(value))
            assertTrue(text.contains("\"${key}\" = \"*XXX\""))
        }
    }

    setGlobalVarTemporary([enable_audit_plugin: true], {
        try {
            catalogs.each { sql "drop catalog if exists ${it}" }
            sql """truncate table __internal_schema.audit_log"""

            sql """
                create catalog ${credentialCatalog} properties (
                    'type' = 'iceberg',
                    'iceberg.catalog.type' = 'rest',
                    'uri' = 'http://127.0.0.1:1',
                    's3.access_key' = '${accessKey}',
                    's3.secret_key' = '${secretKey}',
                    's3.endpoint' = 'http://127.0.0.1:1',
                    's3.region' = 'us-east-1',
                    'iceberg.rest.security.type' = 'oauth2',
                    'iceberg.rest.oauth2.credential' = '${oauthCredential}',
                    'iceberg.rest.oauth2.server-uri' = 'http://127.0.0.1:1/oauth/tokens'
                )
            """
            sql """
                create catalog ${tokenCatalog} properties (
                    'type' = 'iceberg',
                    'iceberg.catalog.type' = 'rest',
                    'uri' = 'http://127.0.0.1:1',
                    'iceberg.rest.security.type' = 'oauth2',
                    'iceberg.rest.oauth2.token' = '${oauthToken}'
                )
            """
            sql """call flush_audit_log()"""

            // Audit statements are independently persisted after parsing, so they must use the
            // same sensitive-key masking contract as SHOW CREATE and printable catalog metadata.
            String credentialStmt = waitForAuditStatement(credentialCatalog)
            assertFalse(credentialStmt.contains(accessKey))
            assertFalse(credentialStmt.contains(secretKey))
            assertFalse(credentialStmt.contains(oauthCredential))
            assertTrue(credentialStmt.contains('"s3.access_key" = "*XXX"'))
            assertTrue(credentialStmt.contains('"s3.secret_key" = "*XXX"'))
            assertTrue(credentialStmt.contains('"iceberg.rest.oauth2.credential" = "*XXX"'))

            String tokenStmt = waitForAuditStatement(tokenCatalog)
            assertFalse(tokenStmt.contains(oauthToken))
            assertTrue(tokenStmt.contains('"iceberg.rest.oauth2.token" = "*XXX"'))

            def icebergCredentials = [
                'iceberg.jdbc.password': 'iceberg-fixture-password',
                'ozone.access_key': 'ozone-fixture-access-key',
                'ozone.secret_key': 'ozone-fixture-secret-key',
                'ozone.session_token': 'ozone-fixture-session-token'
            ]
            def paimonCredentials = ['paimon.jdbc.password': 'paimon-fixture-password']
            // Metadata display and auditing do not initialize either JDBC metastore.
            sql """
                create catalog ${icebergJdbcCatalog} properties (
                    'type' = 'iceberg',
                    'iceberg.catalog.type' = 'jdbc',
                    'uri' = 'jdbc:mysql://127.0.0.1:1/audit_masking',
                    'iceberg.jdbc.catalog_name' = 'audit_masking',
                    'warehouse' = 's3://audit-masking/iceberg',
                    'fs.ozone.support' = 'true',
                    'ozone.endpoint' = 'http://127.0.0.1:1',
                    ${propertyAssignments(icebergCredentials)}
                )
            """
            sql """
                create catalog ${paimonJdbcCatalog} properties (
                    'type' = 'paimon',
                    'paimon.catalog.type' = 'jdbc',
                    'uri' = 'jdbc:mysql://127.0.0.1:1/audit_masking',
                    'warehouse' = 's3://audit-masking/paimon',
                    'fs.s3.support' = 'true',
                    's3.endpoint' = 'http://127.0.0.1:1',
                    's3.region' = 'us-east-1',
                    ${propertyAssignments(paimonCredentials)}
                )
            """

            def credentialsByCatalog = [(icebergJdbcCatalog): icebergCredentials, (paimonJdbcCatalog): paimonCredentials]
            credentialsByCatalog.each { catalog, credentials ->
                assertMaskedProperties(sql("show create catalog ${catalog}")[0][1].toString(), credentials)
                def shownProperties = sql("show catalog ${catalog}").collectEntries { [(it[0]): it[1]] }
                credentials.keySet().each { key -> assertEquals('*XXX', shownProperties[key]) }
                assertMaskedProperties(waitForAuditStatement(catalog), credentials)

                def updatedCredentials = credentials.collectEntries { key, value -> [(key): "updated-${value}"] }
                sql "alter catalog ${catalog} set properties (${propertyAssignments(updatedCredentials)})"
                assertMaskedProperties(waitForAuditStatement(catalog, "alter"), updatedCredentials)
            }
        } finally {
            catalogs.each { sql "drop catalog if exists ${it}" }
        }
    })
}
