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

package org.apache.doris.arrowflight.auth2;

import org.apache.doris.arrowflight.sessions.FlightSessionsManager;
import org.apache.doris.authentication.AuthenticationBindingTestBase;
import org.apache.doris.common.Config;
import org.apache.doris.mysql.authenticate.AuthenticateResponse;
import org.apache.doris.mysql.authenticate.AuthenticatorManager;
import org.apache.doris.qe.ConnectContext;

import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class FlightCredentialValidatorTest extends AuthenticationBindingTestBase {
    @Test
    public void testABoundUserIsRefusedWithoutSecureTransport() throws Exception {
        execute("CREATE USER 'alice' IDENTIFIED WITH AUTHENTICATION INTEGRATION bound AS 'external'");
        FlightSessionsManager sessions = Mockito.mock(FlightSessionsManager.class);
        FlightCredentialValidator flight = new FlightCredentialValidator(new AuthenticatorManager("default"), sessions);
        FlightRuntimeException refusal = Assertions.assertThrows(FlightRuntimeException.class,
                () -> flight.validate("alice", "external"));
        Assertions.assertEquals(FlightStatusCode.UNAUTHENTICATED, refusal.status().code());
        Assertions.assertTrue(refusal.status().description().contains("secure transport"));
        Mockito.verifyNoInteractions(sessions);
    }

    @Test
    public void testFlightUsesLocalPasswordBeforeConfiguredChainAndPreservesJitIdentity() throws Exception {
        execute("CREATE USER 'alice' IDENTIFIED BY 'local-secret'");
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "binding_test");
        properties.put("enable_jit_user", "true");
        integrations.createAuthenticationIntegration("jit", false, properties, "", "root");
        FlightSessionsManager sessions = Mockito.mock(FlightSessionsManager.class);
        FlightCredentialValidator flight = new FlightCredentialValidator(new AuthenticatorManager("default"), sessions);

        String savedChain = Config.authentication_chain;
        Config.authentication_chain = "jit";
        try {
            flight.validate("alice", "local-secret");
            flight.validate("alice", "external");
            flight.validate("new_user", "external");
        } finally {
            Config.authentication_chain = savedChain;
        }

        ArgumentCaptor<AuthenticateResponse> result = ArgumentCaptor.forClass(AuthenticateResponse.class);
        Mockito.verify(sessions, Mockito.times(3)).openSession(result.capture(), Mockito.anyString());
        List<AuthenticateResponse> responses = result.getAllValues();
        Assertions.assertEquals(user("alice").getUserIdentity(), responses.get(0).getUserIdentity());
        Assertions.assertNull(responses.get(0).getPrincipal());
        Assertions.assertEquals(user("alice").getUserIdentity(), responses.get(1).getUserIdentity());
        Assertions.assertEquals("external", responses.get(1).getPrincipal().getExternalPrincipal().orElseThrow());
        Assertions.assertTrue(responses.get(2).isTemp());
        Assertions.assertEquals("new_user", responses.get(2).getUserIdentity().getQualifiedUser());
        Assertions.assertSame(context, ConnectContext.get());
    }
}
