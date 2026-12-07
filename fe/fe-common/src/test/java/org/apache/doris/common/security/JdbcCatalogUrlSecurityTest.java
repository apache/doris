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

package org.apache.doris.common.security;

import org.apache.doris.common.Config;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class JdbcCatalogUrlSecurityTest {
    private static final String MYSQL_URL = "jdbc:mysql://db.example/app?";

    @Test
    public void testAllowsSafeMysqlPropertiesAndOtherDrivers() {
        JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl("jdbc:mysql://db.example/app");
        JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(MYSQL_URL + "connectTimeout=5000&allowLoadLocalInfile=false"
                + "&allowUrlInLocalInfile=NO&allowLoadLocalInfileInPath=");
        JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(MYSQL_URL + "connectionAttributes=tag:allowLoadLocalInfile%3Dtrue");
        JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl("jdbc:mysql://address=(host=db.example)(port=3306)"
                + "(allowLoadLocalInfile=false)(allowLoadLocalInfileInPath=)/app");
        JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl("jdbc:mysql:replication://[::1]:3306,(host=db.example,port=3306,"
                + "allowUrlInLocalInfile=false)/app");
        JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl("jdbc:postgresql://db.example/app?allowLoadLocalInfile=true");
    }

    @Test
    public void testRejectsRawClosingParenthesisInQuotedLegacyHostPassword() {
        String url = "jdbc:mysql://address=(host=db.example)(password='p(a)ss')/app";
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(url));
        Assertions.assertEquals("Invalid MySQL jdbc_url host properties", error.getMessage());
    }

    @Test
    public void testPreservesQuotedLegacyHostPassword() {
        String url = "jdbc:mysql://address=(host=db.example)(password='sample')/app";
        Assertions.assertEquals(url + "?allowLoadLocalInfile=false",
                JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(url));
    }

    @Test
    public void testAllowsQuotedDisabledLegacyHostOption() {
        String url = "jdbc:mysql://address=(host=db.example)(allowLoadLocalInfile=\"false\")/app";
        Assertions.assertEquals(url + "?allowLoadLocalInfile=false",
                JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(url));
    }

    @Test
    public void testRejectsUnsafeGlobalMysqlProperties() {
        assertMySqlOptionRejected(MYSQL_URL + "allowLoadLocalInfile=true", "allowLoadLocalInfile");
        assertMySqlOptionRejected(MYSQL_URL + "ALLOWURLINLOCALINFILE=Yes", "allowUrlInLocalInfile");
        assertMySqlOptionRejected(MYSQL_URL + "allowLoadLocalInfileInPath=%2Fshared", "allowLoadLocalInfileInPath");
        assertMySqlOptionRejected(MYSQL_URL + "allowLoadLocalInfile=true&allowLoadLocalInfile=false",
                "allowLoadLocalInfile");
        assertMySqlOptionRejected(MYSQL_URL + "allowLoadLocal%49nfile=%74rue", "allowLoadLocalInfile");
    }

    @Test
    public void testRejectsUnsafeHostMysqlProperties() {
        assertMySqlOptionRejected("jdbc:mysql://address=(host=db.example)(allowLoadLocalInfile=true)/app",
                "allowLoadLocalInfile");
        assertMySqlOptionRejected("jdbc:mysql:loadbalance://db.example,"
                + "(host=replica.example,allowUrlInLocalInfile=true)/app?allowUrlInLocalInfile=false",
                "allowUrlInLocalInfile");
        assertMySqlOptionRejected("jdbc:mysql://[(host=db.example,allowLoadLocalInfileInPath=%2Fshared)]/app",
                "allowLoadLocalInfileInPath");
    }

    @Test
    public void testMalformedMysqlOptionErrorsOmitUrlValues() {
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(MYSQL_URL + "allowLoadLocalInfile=%invalid"));
        Assertions.assertEquals("Invalid percent encoding in MySQL jdbc_url", error.getMessage());
    }

    @Test
    public void testUsesConfiguredMysqlRestrictionsForGlobalAndHostOptions() {
        String[] original = Config.jdbc_mysql_restricted_url_parameters;
        try {
            JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(MYSQL_URL + "allowMultiQueries=false");
            Config.jdbc_mysql_restricted_url_parameters = new String[] {"allowLoadLocalInfile", "allowMultiQueries"};
            assertMySqlOptionRejected(MYSQL_URL + "ALLOWMULTIQUERIES=false", "allowMultiQueries");
            assertMySqlOptionRejected("jdbc:mysql://address=(host=db.example)(allowMultiQueries=)/app",
                    "allowMultiQueries");
            assertMySqlOptionRejected(MYSQL_URL + "allowLoadLocalInfile=true", "allowLoadLocalInfile");
            JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(MYSQL_URL + "allowLoadLocalInfile=false");
            JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(MYSQL_URL + "allowUrlInLocalInfile=true");
        } finally {
            Config.jdbc_mysql_restricted_url_parameters = original;
        }
    }

    @Test
    public void testPreparesCanonicalMysqlDefault() {
        Assertions.assertEquals(MYSQL_URL + "allowLoadLocalInfile=false",
                JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl("jdbc:mysql://db.example/app#catalog-note"));
        Assertions.assertEquals(MYSQL_URL + "allowLoadLocalInfile=NO",
                JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(MYSQL_URL + "allowLoadLocalInfile=NO"));
    }

    @Test
    public void testPreservesSpacesOutsideMysqlPolicyEdits() {
        String url = MYSQL_URL + "password=example value";
        Assertions.assertEquals(MYSQL_URL + "allowLoadLocalInfile=false&password=example value#catalog-note",
                JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(url + "#catalog-note"));
        String explicit = url + "&allowLoadLocal Infile = false";
        Assertions.assertEquals(explicit, JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(explicit));
        Assertions.assertEquals(url + "&  allowLoadLocalInfile=false",
                JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(url + "&  "));
        assertMySqlOptionRejected(MYSQL_URL + "allowLoadLocal Infile = true", "allowLoadLocalInfile");
    }

    @Test
    public void testChecksAliasesInMysqlHostProperties() {
        String[] original = Config.jdbc_mysql_restricted_url_parameters;
        try {
            Config.jdbc_mysql_restricted_url_parameters = new String[] {"connectionTimeZone"};
            assertMySqlOptionRejected("jdbc:mysql://(host=db.example,serverTimezone=UTC)/app", "connectionTimeZone");
        } finally {
            Config.jdbc_mysql_restricted_url_parameters = original;
        }
    }

    private static void assertMySqlOptionRejected(String url, String optionName) {
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(url));
        Assertions.assertEquals("MySQL jdbc_url disallows " + optionName, error.getMessage());
    }
}
