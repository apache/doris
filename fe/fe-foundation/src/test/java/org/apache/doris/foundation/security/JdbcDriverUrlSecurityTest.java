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

package org.apache.doris.foundation.security;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for the mandatory, non-configurable driver_url security rule in
 * {@link JdbcDriverUrlSecurity#check(String)}, shared by the jdbc, iceberg-jdbc and paimon-jdbc catalogs.
 * The per-connector tests assert only that each catalog type reaches this rule; the rule's own semantics
 * are pinned here, once.
 */
public class JdbcDriverUrlSecurityTest {

    @Test
    public void testPreservesQuotedLegacyHostPath() {
        String[] restrictions = {"allowLoadLocalInfile"};
        for (String quote : new String[] {"'", "\""}) {
            String url = "jdbc:mysql://address=(host=db.example)(trustCertificateKeyStoreUrl=" + quote
                    + "file:/etc/certs/example store.jks" + quote + ")/app";
            Assertions.assertEquals(url + "?allowLoadLocalInfile=false",
                    JdbcDriverUrlSecurity.prepareMySqlJdbcUrl(url, restrictions));
        }
    }

    @ParameterizedTest
    @ValueSource(chars = {'\'', '"'})
    public void testRejectsRawClosingParenthesisInQuotedAddressValue(char quote) {
        String url = "jdbc:mysql://address=(host=db.invalid)(connectionAttributes=" + quote
                + "label:sample)value" + quote + ")/app";
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> JdbcDriverUrlSecurity.prepareMySqlJdbcUrl(url, new String[0]));
        Assertions.assertEquals("Invalid MySQL jdbc_url host properties", error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(chars = {'\'', '"'})
    public void testPreservesEncodedClosingParenthesisInQuotedAddressValue(char quote) {
        String url = "jdbc:mysql://address=(host=db.invalid)(connectionAttributes=" + quote
                + "label:sample%29value" + quote + ")/app";
        Assertions.assertEquals(url, JdbcDriverUrlSecurity.prepareMySqlJdbcUrl(url, new String[0]));
    }

    @Test
    public void testPreservesEncodedModernHostPath() {
        String url = "jdbc:mysql://(host=db.example,trustCertificateKeyStoreUrl=file:%2Fetc%2Fexample.jks)/app";
        Assertions.assertEquals(url + "?allowLoadLocalInfile=false",
                JdbcDriverUrlSecurity.prepareMySqlJdbcUrl(url, new String[] {"allowLoadLocalInfile"}));
    }

    @Test
    public void testPreservesLiteralHashAndPreparesSharedMysqlQueryDefault() {
        String base = "jdbc:mysql://db.example/app?";
        String options = "trustCertificateKeyStorePassword=example#value&connectTimeout=5000";
        String[] restrictions = {"allowLoadLocalInfile"};
        String expected = base + "allowLoadLocalInfile=false&" + options;
        Assertions.assertEquals(expected, JdbcDriverUrlSecurity.prepareMySqlJdbcUrl(base + options, restrictions));
        Assertions.assertEquals(expected, JdbcDriverUrlSecurity.prepareMySqlJdbcUrl(expected, restrictions));
        Assertions.assertEquals(base + options,
                JdbcDriverUrlSecurity.prepareMySqlJdbcUrl(base + options, new String[0]));
    }

    @Test
    public void testValidatesBothMysqlQueryInterpretations() {
        String base = "jdbc:mysql://db.example/app?";
        String[] restrictions = {"connectTimeout"};
        for (String options : new String[] {
                "trustCertificateKeyStorePassword=example#value&connectTimeout=5000",
                "connectTimeout#catalog-note"
        }) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> JdbcDriverUrlSecurity.prepareMySqlJdbcUrl(base + options, restrictions));
            Assertions.assertEquals("MySQL jdbc_url disallows connectTimeout", error.getMessage());
        }
    }

    // ---- rejected ----

    @Test
    public void testBareNameTraversalRejected() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> JdbcDriverUrlSecurity.check("../evil.jar"));
    }

    @Test
    public void testBareNameWithDirectoryRejected() {
        // A scheme-less driver_url must be a plain file name; any '/' fails the charset check.
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> JdbcDriverUrlSecurity.check("sub/dir/driver.jar"));
    }

    @Test
    public void testBareNameSpecialCharsRejected() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> JdbcDriverUrlSecurity.check("driver.jar; rm -rf /"));
    }

    @Test
    public void testFileUrlTraversalRejected() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> JdbcDriverUrlSecurity.check(
                        "file:///opt/doris/plugins/jdbc_drivers/../../etc/evil.jar"));
    }

    @Test
    public void testHttpUrlTraversalRejected() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> JdbcDriverUrlSecurity.check("http://host/a/../b.jar"));
    }

    @Test
    public void testEncodedTraversalRejected() {
        // %2e%2e decodes to "..", which must be caught on the decoded path.
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> JdbcDriverUrlSecurity.check(
                        "file:///opt/doris/plugins/jdbc_drivers/%2e%2e/%2e%2e/etc/evil.jar"));
    }

    // ---- accepted ----

    @Test
    public void testPlainJarNameAllowed() {
        Assertions.assertDoesNotThrow(
                () -> JdbcDriverUrlSecurity.check("mysql-connector-j-8.4.0.jar"));
        Assertions.assertDoesNotThrow(
                () -> JdbcDriverUrlSecurity.check("postgresql-42.5.0.jar"));
    }

    @Test
    public void testNormalHttpsUrlAllowed() {
        Assertions.assertDoesNotThrow(() -> JdbcDriverUrlSecurity.check(
                "https://bucket.s3.amazonaws.com/regression/jdbc_driver/mysql-connector-j-8.4.0.jar"));
    }

    @Test
    public void testNormalFileUrlAllowed() {
        Assertions.assertDoesNotThrow(() -> JdbcDriverUrlSecurity.check(
                "file:///opt/doris/plugins/jdbc_drivers/mysql-connector-j-8.4.0.jar"));
    }
}
