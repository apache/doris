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
}
