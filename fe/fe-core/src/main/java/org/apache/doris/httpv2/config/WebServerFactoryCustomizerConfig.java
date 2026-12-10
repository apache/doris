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

package org.apache.doris.httpv2.config;

import org.apache.doris.common.Config;
import org.apache.doris.tls.server.HttpServerTlsProviderFactory;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.jetty.ee11.webapp.WebAppContext;
import org.eclipse.jetty.ee11.websocket.server.config.JettyWebSocketServletContainerInitializer;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.SecureRequestCustomizer;
import org.eclipse.jetty.server.ServerConnector;
import org.springframework.boot.jetty.ConfigurableJettyWebServerFactory;
import org.springframework.boot.jetty.servlet.JettyServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Configuration;

import java.util.Collections;

@Configuration
public class WebServerFactoryCustomizerConfig implements WebServerFactoryCustomizer<ConfigurableJettyWebServerFactory> {
    private static final Logger LOG = LogManager.getLogger(WebServerFactoryCustomizerConfig.class);

    @Override
    public void customize(ConfigurableJettyWebServerFactory factory) {
        HttpServerTlsProviderFactory.create().customize(factory);
        // Set HTTP header size for all connectors
        factory.addServerCustomizers(server -> {
            for (org.eclipse.jetty.server.Connector connector : server.getConnectors()) {
                if (connector instanceof ServerConnector) {
                    ServerConnector serverConnector = (ServerConnector) connector;
                    HttpConnectionFactory httpFactory =
                            serverConnector.getConnectionFactory(HttpConnectionFactory.class);
                    if (httpFactory != null) {
                        HttpConfiguration httpConfig = httpFactory.getHttpConfiguration();
                        httpConfig.setRequestHeaderSize(Config.jetty_server_max_http_header_size);
                        // Apply the unconsumed request content read limit to every HTTP connector.
                        httpConfig.setMaxUnconsumedRequestContentReads(
                                Config.jetty_server_max_unconsumed_request_content_reads);
                        applySniHostCheck(httpConfig, Config.https_sni_host_check);
                    }
                }
            }
        });

        ((JettyServletWebServerFactory) factory).addServerCustomizers(server -> {
            WebAppContext context = server.getDescendant(WebAppContext.class);
            if (context != null) {
                try {
                    JettyWebSocketServletContainerInitializer.configure(context, null);
                } catch (Exception e) {
                    LOG.error("Failed to initialize WebSocket support", e);
                    throw new RuntimeException("Failed to initialize WebSocket support", e);
                }
            }
        });

        if (Config.enable_https) {
            ((JettyServletWebServerFactory) factory).setConfigurations(
                    Collections.singletonList(new HttpToHttpsJettyConfig())
            );

            factory.addServerCustomizers(server -> {
                if (server.getConnectors() != null && server.getConnectors().length > 0) {
                    ServerConnector existingConnector = (ServerConnector) server.getConnectors()[0];
                    HttpConnectionFactory httpFactory =
                            existingConnector.getConnectionFactory(HttpConnectionFactory.class);
                    if (httpFactory != null) {
                        HttpConfiguration httpConfig = httpFactory.getHttpConfiguration();
                        httpConfig.setSecurePort(Config.https_port);
                        httpConfig.setSecureScheme("https");
                    }
                }
            });
        }
    }

    // Spring Boot's SslServerCustomizer builds the https connector with a SecureRequestCustomizer, whose sniHostCheck
    // is true by default, before the server customizers run. A plain http connector has no SecureRequestCustomizer.
    // In Jetty 12 the check also runs when the client sends no SNI (Jetty 9.4 skipped it): the Host is matched
    // against the server certificate, so a request by IP gets "400 Invalid SNI" when the certificate names only a
    // host name.
    // "default" leaves the connector untouched, so a policy set by Jetty or by a custom HttpServerTlsProvider is
    // inherited; only an explicit true/false overrides it. The value is already validated by OptionsConfHandler.
    static void applySniHostCheck(HttpConfiguration httpConfig, String sniHostCheck) {
        if (!"true".equalsIgnoreCase(sniHostCheck) && !"false".equalsIgnoreCase(sniHostCheck)) {
            return;
        }
        SecureRequestCustomizer secureCustomizer = httpConfig.getCustomizer(SecureRequestCustomizer.class);
        if (secureCustomizer != null) {
            secureCustomizer.setSniHostCheck(Boolean.parseBoolean(sniHostCheck));
        }
    }
}
