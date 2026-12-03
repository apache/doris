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

import java.util.List;
import java.util.Map;

public class JdbcTlsStoreUrlSecurityTest {
    @Test
    public void projectsJdkUrlSyntaxAndPortsWithoutRetainingCredentialOrPathData() {
        Map<String, String> examples = Map.of(
                "HTTP://store.example.com/keys", "http://store.example.com:80",
                "https://store.example.com/keys", "https://store.example.com:443",
                "https://fixture:secret@store.example.com:9443/private?token=fixture#ignored",
                "https://store.example.com:9443",
                "\tURL:HtTpS://store.example.com:9443/a path \r\n", "https://store.example.com:9443",
                "url:http://[2001:db8::1]:9000/keys", "http://[2001:db8::1]:9000");
        examples.forEach((value, expected) -> Assertions.assertEquals(List.of(expected),
                JdbcTlsStoreUrlSecurity.endpointValues(value), value));
    }

    @Test
    public void preservesLocalFileFormsWithoutRequiringAnExistingStore() {
        for (String value : List.of("file:///fixtures/store.jks", "file:/fixtures/store.jks", "file:store.jks",
                "FILE:relative stores/client.jks", "file://LOCALHOST/fixtures/store.jks",
                "file://~/fixtures/store.jks", "file://fixture:secret@localhost:1234/fixtures/store.jks",
                "file://fixture@~:1234/fixtures/store.jks", "url:FiLe:local stores/store.jks")) {
            Assertions.assertEquals(List.of(), JdbcTlsStoreUrlSecurity.endpointValues(value), value);
        }
    }

    @Test
    public void emptyOptionsHaveNoCatalogSuppliedEndpoint() {
        Assertions.assertEquals(List.of(), JdbcTlsStoreUrlSecurity.endpointValues(null));
        Assertions.assertEquals(List.of(), JdbcTlsStoreUrlSecurity.endpointValues(""));
    }

    @Test
    public void mariaDbKeepsUriAndLocalFallbackSemanticsWithoutReadingMaterial() {
        Assertions.assertEquals(List.of("https://cert.example.com:9443"),
                JdbcTlsStoreUrlSecurity.mariaDbEndpointValues("https://fixture:secret@cert.example.com:9443/cert"));
        for (String value : List.of("/fixtures/cert.pem", "cert.pem", "file:///fixtures/cert.pem",
                "-----BEGIN CERTIFICATE-----fixture", "http%3A%2F%2F127.0.0.1%2Fcert")) {
            Assertions.assertEquals(List.of(), JdbcTlsStoreUrlSecurity.mariaDbEndpointValues(value), value);
        }
        for (String value : List.of("ftp://cert.example.com/cert", "jar:http://cert.example.com/certs.jar!/cert",
                "file://127.0.0.1/cert")) {
            Assertions.assertFalse(JdbcTlsStoreUrlSecurity.mariaDbEndpointValues(value).isEmpty(), value);
        }
    }

    @Test
    public void suppliedAliasesRetainEveryApplicableDriverInterpretation() {
        Assertions.assertFalse(JdbcTlsStoreUrlSecurity.storePropertyEndpointValues(
                "clientCertificateKeyStoreUrl", "relative-store.jks", true).isEmpty());
        Assertions.assertEquals(List.of(), JdbcTlsStoreUrlSecurity.storePropertyEndpointValues(
                "CLIENTCERTIFICATEKEYSTOREURL", "relative-store.jks", true));
        Assertions.assertEquals(List.of("https://cert.example.com:443"),
                JdbcTlsStoreUrlSecurity.storePropertyEndpointValues(
                        "SERVERSSLCERT", "https://cert.example.com/cert", true));
    }

    @Test
    public void definitiveMariaDbGrammarKeepsCanonicalLocalAliasesLocal() {
        for (String key : List.of("clientCertificateKeyStoreUrl", "trustCertificateKeyStoreUrl")) {
            for (String value : List.of("/fixtures/client.jks", "relative-store.jks",
                    "-----BEGIN CERTIFICATE-----fixture")) {
                Assertions.assertEquals(List.of(), JdbcTlsStoreUrlSecurity.storePropertyEndpointValues(
                        key, value, false, true));
                Assertions.assertFalse(JdbcTlsStoreUrlSecurity.storePropertyEndpointValues(
                        key, value, true, true).isEmpty());
            }
        }
    }

    @Test
    public void uriAliasesSelectTheApplicableStoreGrammars() {
        Assertions.assertFalse(JdbcTlsStoreUrlSecurity.mayUseConnectorJ("jdbc:mariadb://catalog.example.com/db"));
        Assertions.assertFalse(JdbcTlsStoreUrlSecurity.mayUseConnectorJ(
                null, " jdbc:mariadb://catalog.example.com/db "));
        Assertions.assertTrue(JdbcTlsStoreUrlSecurity.mayUseConnectorJ("jdbc:mariadb://catalog.example.com/db",
                "jdbc:mysql://catalog.example.com/db?permitMysqlScheme=true"));
        Assertions.assertTrue(JdbcTlsStoreUrlSecurity.mayUseConnectorJ("jdbc:mysql://catalog.example.com/db"));
        Assertions.assertTrue(JdbcTlsStoreUrlSecurity.mayUseConnectorJ((String) null));
    }

}
