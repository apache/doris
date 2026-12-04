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

package org.apache.doris.connector;

import org.apache.doris.cloud.security.SecurityChecker;
import org.apache.doris.common.DdlException;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

class CatalogEndpointSecurityTest {
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "https://catalog.example/v1/config|-1|catalog.example|443",
            "HTTP://catalog.example/path|-1|catalog.example|80",
            "https://catalog.example:8443/config|-1|catalog.example|8443",
            "http://user:password@catalog.example/a,b?x=c,d|-1|catalog.example|80",
            "http://%63atalog.example/config|-1|catalog.example|80",
            "https://[2001:db8::1]/v1/config|-1|2001:db8::1|443",
            "thrift://catalog.example:9083/service|-1|catalog.example|9083",
            "thrift://user@catalog.example:9083/service?x=y#fragment|-1|catalog.example|9083",
            "thrift://[2001:db8::2]:9083|-1|2001:db8::2|9083",
            "catalog.example:9083|-1|catalog.example|9083",
            "localhost:9083|-1|localhost|9083",
            "127.0.0.1:9083|-1|127.0.0.1|9083",
            "catalog.example.:9083|-1|catalog.example.|9083",
            "catalog.example:9083/service|-1|catalog.example|9083",
            "[2001:db8::3]:9083|-1|2001:db8::3|9083",
            "catalog.example|443|catalog.example|443",
            "catalog.example:8443|443|catalog.example|8443",
            "user:password@catalog.example/path|443|catalog.example|443",
            "[2001:db8::4]|443|2001:db8::4|443",
            "https://catalog.example/path|9083|catalog.example|443"
    })
    void checksTheParsedDestination(String value, int defaultPort, String host, int port) throws Exception {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = defaultPort < 0 ? ConnectorSecuritySurface.ofSsrfEndpoints("uri")
                : ConnectorSecuritySurface.EMPTY.withSsrfEndpoints(defaultPort, "uri");
        CatalogEndpointSecurity.validate("fixture", surface, Map.of("uri", value), checker);
        Assertions.assertEquals(List.of(host + ":" + port), checker.destinations);
        Assertions.assertEquals(1, checker.started);
        Assertions.assertEquals(1, checker.stopped);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "catalog.example|-1",
            "catalog.example:0|-1",
            "catalog.example:65536|-1",
            "https://catalog.example:0|-1",
            "https://catalog.example:65536|-1",
            "thrift://catalog.example|-1",
            "thrift://catalog.example|9083",
            "http://|-1",
            "file:///tmp/fixture|-1",
            "https://user:password@|-1",
            "${endpoint}|443",
            "http://${host}:8080|-1"
    })
    void rejectsUnresolvedActiveDestinations(String value, int defaultPort) {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = defaultPort < 0 ? ConnectorSecuritySurface.ofSsrfEndpoints("uri")
                : ConnectorSecuritySurface.EMPTY.withSsrfEndpoints(defaultPort, "uri");
        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("fixture", surface, Map.of("uri", value), checker));
        Assertions.assertFalse(failure.getMessage().contains("password"));
        Assertions.assertNull(failure.getCause());
        Assertions.assertTrue(checker.destinations.isEmpty());
        Assertions.assertEquals(0, checker.started);
    }

    @ParameterizedTest
    @ValueSource(strings = {"bad host:9083", "bad@host:9083", "host?query:9083", "host#fragment:9083",
            "bad%20host:9083", "bad\thost:9083"})
    void rejectsMalformedBareAuthoritiesBeforeAnyProbe(String value) {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("uri");
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("fixture", surface, Map.of("uri", value), checker));
        Assertions.assertTrue(checker.destinations.isEmpty());
        Assertions.assertEquals(0, checker.started);
        Assertions.assertEquals(0, checker.stopped);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void projectedDestinationsKeepCommasWhenRawPropertyIsAList(boolean projectionFirst) throws Exception {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.EMPTY;
        if (projectionFirst) {
            surface = surface.withSsrfEndpointValues("nodes", "https://first.example/a,b?x=c,d",
                    "https://second.example/path").withCommaSeparatedSsrfEndpoints("nodes");
        } else {
            surface = surface.withCommaSeparatedSsrfEndpoints("nodes")
                    .withSsrfEndpointValues("nodes", "https://first.example/a,b?x=c,d",
                            "https://second.example/path");
        }
        CatalogEndpointSecurity.validate("fixture", surface, Map.of("nodes", "${dormant}"), checker);
        Assertions.assertEquals(List.of("first.example:443", "second.example:443"), checker.destinations);
    }

    @Test
    void explicitListsAreSplitButCommasInsideSingleUrlsAreRetained() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("uri")
                .withCommaSeparatedSsrfEndpoints("nodes");
        CatalogEndpointSecurity.validate("fixture", surface, Map.of(
                "uri", "http://catalog.example/a,b?x=c,d",
                "nodes", "thrift://first.example:9083, thrift://second.example:9084"), checker);
        Assertions.assertEquals(List.of("catalog.example:80", "first.example:9083", "second.example:9084"),
                checker.destinations);
    }

    @Test
    void allDestinationsAreParsedBeforeAnyProbe() {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("first", "second");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("fixture", surface,
                Map.of("first", "https://first.example", "second", "not-an-authority"), checker));
        Assertions.assertTrue(checker.destinations.isEmpty());
        Assertions.assertEquals(0, checker.started);
    }

    @Test
    void emptyRawListItemsAreRejectedBeforeAnyProbe() {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.EMPTY.withCommaSeparatedSsrfEndpoints("nodes");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("fixture", surface,
                Map.of("nodes", "thrift://first.example:9083,"), checker));
        Assertions.assertTrue(checker.destinations.isEmpty());
        Assertions.assertEquals(0, checker.started);
    }

    @Test
    void dormantRawValuesDoNotEraseIndependentDerivedDestinations() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("saved")
                .withCommaSeparatedSsrfEndpoints("saved")
                .withSsrfEndpointValues("saved")
                .withSsrfEndpointValues("derived", "https://derived.example");
        CatalogEndpointSecurity.validate("fixture", surface, Map.of("saved", "${ignored}"), checker);
        Assertions.assertEquals(List.of("derived.example:443"), checker.destinations);
    }

    @Test
    void duplicateDestinationsAreProbedOncePerValidation() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("uri", "alias")
                .withSsrfEndpointValues("derived", "thrift://Catalog.Example:443/path");
        Map<String, String> properties = Map.of(
                "uri", "https://catalog.example", "alias", "CATALOG.EXAMPLE:443");
        CatalogEndpointSecurity.validate("fixture", surface, properties, checker);
        CatalogEndpointSecurity.validate("fixture", surface, properties, checker);
        Assertions.assertEquals(List.of("catalog.example:443", "catalog.example:443"), checker.destinations);
    }

    @Test
    void ipv6AddressCaseIsNormalizedWithoutChangingScopeIdentifiers() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("first", "same", "other");
        CatalogEndpointSecurity.validate("fixture", surface, Map.of(
                "first", "[fe80::A%ZoneA]:9083",
                "same", "thrift://[fe80::a%ZoneA]:9083",
                "other", "[fe80::a%zonea]:9083"), checker);
        Assertions.assertEquals(List.of("fe80::a%ZoneA:9083", "fe80::a%zonea:9083"), checker.destinations);
        Assertions.assertEquals(2, checker.started);
        Assertions.assertEquals(2, checker.stopped);
    }

    @Test
    void disabledPolicyDoesNotParseOrProbe() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        checker.enabled = false;
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("uri");
        CatalogEndpointSecurity.validate("fixture", surface, Map.of("uri", "${unresolved}"), checker);
        Assertions.assertTrue(checker.destinations.isEmpty());
        Assertions.assertEquals(0, checker.started);
        Assertions.assertEquals(0, checker.stopped);
    }

    @Test
    void absentAndBlankOptionalValuesDoNotCreateDestinations() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("missing", "blank");
        CatalogEndpointSecurity.validate("fixture", surface, Map.of("blank", "  "), checker);
        Assertions.assertTrue(checker.destinations.isEmpty());
    }

    @Test
    void policyRejectionStopsProbingAndAlwaysReleasesTheHook() {
        RecordingChecker checker = new RecordingChecker();
        checker.reject = true;
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("first", "second");
        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("fixture", surface,
                        Map.of("first", "https://first.example", "second", "https://second.example"), checker));
        Assertions.assertTrue(failure.getMessage().contains("rejected by the SSRF policy"));
        Assertions.assertEquals(List.of("first.example:443"), checker.destinations);
        Assertions.assertEquals(1, checker.started);
        Assertions.assertEquals(1, checker.stopped);
    }

    private static final class RecordingChecker extends SecurityChecker {
        private final List<String> destinations = new ArrayList<>();
        private boolean enabled = true;
        private boolean reject;
        private int started;
        private int stopped;

        @Override
        public String getSafeJdbcUrl(String value) {
            return value;
        }

        @Override
        public boolean isEnabled() {
            return enabled;
        }

        @Override
        public void startSSRFChecking(String value) {
            throw new AssertionError("Endpoint admission uses the socket policy");
        }

        @Override
        public void startSSRFChecking() {
            started++;
        }

        @Override
        public void stopSSRFChecking() {
            stopped++;
        }

        @Override
        protected void doConnect(String host, int port, int timeout) {
            destinations.add(host + ":" + port);
            if (reject) {
                throw new SecurityException("fixture policy rejection");
            }
        }
    }
}
