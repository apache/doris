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

package org.apache.doris.auth.certificate;

import java.security.cert.X509Certificate;

/** The certificate check of the unit tests. It checks nothing, like the built-in one, unless a test brings its own. */
public class TestCertificateRuntimeAuthService implements CertificateRuntimeAuthService {
    private static final CertificateRuntimeAuthService BUILT_IN = new NoOpCertificateRuntimeAuthService();

    private static volatile CertificateRuntimeAuthService current = BUILT_IN;

    /** The certificate check from now on; null for the built-in one. */
    public static void use(CertificateRuntimeAuthService service) {
        current = service == null ? BUILT_IN : service;
    }

    @Override
    public CertificateAuthDecision authenticateLive(String userName, String remoteIp, X509Certificate clientCert) {
        return current.authenticateLive(userName, remoteIp, clientCert);
    }

    @Override
    public CertificateAuthDecision authenticateForwarded(String userName, String remoteIp,
            ForwardedCertificateInfo certInfo) {
        return current.authenticateForwarded(userName, remoteIp, certInfo);
    }
}
