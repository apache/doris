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

package org.apache.doris.authentication;

/** Transport requirements of authentication integration types that handle bearer credentials. */
public final class AuthenticationTransportPolicy {
    public static final String SECURE_TRANSPORT_REQUIRED = "Authentication requires secure transport";

    private AuthenticationTransportPolicy() {
    }

    public static boolean requiresSecureTransport(String integrationType) {
        // TODO: Add a secure-transport capability to the authentication SPI in a separate change,
        // with compatibility coverage for existing plugins and defaults for bearer credential handlers.
        return "oidc".equalsIgnoreCase(integrationType) || "aws_iam".equalsIgnoreCase(integrationType);
    }

    public static final class SecureTransportRequiredException extends AuthenticationException {
        public SecureTransportRequiredException() {
            super(SECURE_TRANSPORT_REQUIRED, AuthenticationFailureType.ACCESS_DENIED);
        }
    }
}
