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

import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.SecureRequestCustomizer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class WebServerFactoryCustomizerConfigTest {

    // A custom HttpServerTlsProvider may have configured the connector already; "default" must keep that policy
    // and only an explicit value may override it.
    @Test
    void defaultInheritsExistingPolicyAndExplicitValueOverridesIt() {
        for (boolean existing : new boolean[] {true, false}) {
            HttpConfiguration httpConfig = new HttpConfiguration();
            SecureRequestCustomizer customizer = new SecureRequestCustomizer();
            customizer.setSniHostCheck(existing);
            httpConfig.addCustomizer(customizer);

            WebServerFactoryCustomizerConfig.applySniHostCheck(httpConfig, "default");
            Assertions.assertEquals(existing, customizer.isSniHostCheck());

            WebServerFactoryCustomizerConfig.applySniHostCheck(httpConfig, "false");
            Assertions.assertFalse(customizer.isSniHostCheck());
            WebServerFactoryCustomizerConfig.applySniHostCheck(httpConfig, "TRUE");
            Assertions.assertTrue(customizer.isSniHostCheck());
        }
    }

    // A plain http connector has no SecureRequestCustomizer; an explicit value must not fail on it.
    @Test
    void explicitValueIgnoresConnectorWithoutSecureCustomizer() {
        HttpConfiguration httpConfig = new HttpConfiguration();
        WebServerFactoryCustomizerConfig.applySniHostCheck(httpConfig, "false");
        Assertions.assertNull(httpConfig.getCustomizer(SecureRequestCustomizer.class));
    }
}
