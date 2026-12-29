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

package org.apache.doris.httpv2.client;

import org.apache.doris.common.Config;
import org.apache.doris.common.util.InternalHttpsUtils;

import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.impl.client.HttpClients;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class OssInternalHttpClientProviderTest {
    private boolean oldEnableHttps;
    private int oldHttpsPort;
    private boolean oldEnableTls;
    private String oldTlsExcludedProtocols;

    @BeforeEach
    public void setUp() {
        oldEnableHttps = Config.enable_https;
        oldHttpsPort = Config.https_port;
        oldEnableTls = Config.enable_tls;
        oldTlsExcludedProtocols = Config.tls_excluded_protocols;
        Config.enable_https = false;
        Config.https_port = 8443;
        Config.enable_tls = false;
        Config.tls_excluded_protocols = "";
    }

    @AfterEach
    public void tearDown() {
        Config.enable_https = oldEnableHttps;
        Config.https_port = oldHttpsPort;
        Config.enable_tls = oldEnableTls;
        Config.tls_excluded_protocols = oldTlsExcludedProtocols;
    }

    @Test
    public void testDefaultConfigurationDoesNotRewriteUrl() {
        OssInternalHttpClientProvider provider = new OssInternalHttpClientProvider();

        Assertions.assertEquals("http://fe-host:8080/rest/v1/session",
                provider.normalizeInternalUrl("http://fe-host:8080/rest/v1/session",
                        InternalHttpClientProvider.Target.FE));
    }

    @Test
    public void testFeUrlRewrittenWhenOpenSourceHttpsEnabled() {
        Config.enable_https = true;
        OssInternalHttpClientProvider provider = new OssInternalHttpClientProvider();

        Assertions.assertEquals("https://fe-host:8443/rest/v1/session",
                provider.normalizeInternalUrl("http://fe-host:8080/rest/v1/session",
                        InternalHttpClientProvider.Target.FE));
    }

    @Test
    public void testEncodedUrlComponentsArePreserved() {
        Config.enable_https = true;
        OssInternalHttpClientProvider provider = new OssInternalHttpClientProvider();

        Assertions.assertEquals("https://fe-host:8443/rest/v1/query?search=a%2Bb#part%201",
                provider.normalizeInternalUrl("http://fe-host:8080/rest/v1/query?search=a%2Bb#part%201",
                        InternalHttpClientProvider.Target.FE));
    }

    @Test
    public void testHttpsInputIsIdempotent() {
        Config.enable_https = true;
        OssInternalHttpClientProvider provider = new OssInternalHttpClientProvider();

        Assertions.assertEquals("https://fe-host:9443/rest/v1/session",
                provider.normalizeInternalUrl("https://fe-host:9443/rest/v1/session",
                        InternalHttpClientProvider.Target.FE));
    }

    @Test
    public void testBeUrlIsNotRewrittenByOpenSourceHttps() {
        Config.enable_https = true;
        OssInternalHttpClientProvider provider = new OssInternalHttpClientProvider();

        Assertions.assertEquals("http://be-host:8040/api/show_config",
                provider.normalizeInternalUrl("http://be-host:8040/api/show_config",
                        InternalHttpClientProvider.Target.BE));
    }

    @Test
    public void testSharedHttpsClientUsesInternalPoolLimits() throws Exception {
        Config.enable_https = true;
        OssInternalHttpClientProvider provider = new OssInternalHttpClientProvider();
        HttpClientBuilder builder = Mockito.spy(HttpClients.custom());
        try (MockedStatic<InternalHttpsUtils> https = Mockito.mockStatic(InternalHttpsUtils.class);
                CloseableHttpClient plain = provider.getHttpClient(InternalHttpClientProvider.Target.BE)) {
            https.when(InternalHttpsUtils::validatedHttpClientBuilder).thenReturn(builder);
            try (CloseableHttpClient client = provider.getHttpClient(InternalHttpClientProvider.Target.FE)) {
                Assertions.assertNotSame(plain, client);
                Assertions.assertSame(client, provider.getHttpClient(InternalHttpClientProvider.Target.FE));
                Mockito.verify(builder).setMaxConnTotal(256);
                Mockito.verify(builder).setMaxConnPerRoute(64);
            }
        }
    }

    @Test
    public void testHttpTlsRequiresCustomProvider() {
        Config.enable_tls = true;
        OssInternalHttpClientProvider provider = new OssInternalHttpClientProvider();

        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> provider.normalizeInternalUrl(
                        "http://fe-host:8030/check", InternalHttpClientProvider.Target.FE));
    }

    @Test
    public void testExcludedHttpTlsKeepsOssProviderAvailable() {
        Config.enable_tls = true;
        Config.tls_excluded_protocols = "brpc, HTTP ";
        OssInternalHttpClientProvider provider = new OssInternalHttpClientProvider();

        Assertions.assertEquals("http://fe-host:8030/check",
                provider.normalizeInternalUrl(
                        "http://fe-host:8030/check", InternalHttpClientProvider.Target.FE));
    }
}
