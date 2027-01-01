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

package org.apache.doris.mysql.authenticate;

import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.Optional;

/**
 * What the login strategy can ask of the connection that is logging in. The strategy decides which credential it
 * needs, and what becomes of the login. How the client is asked, and how it is told, is up to its protocol, which
 * implements this interface. There is one object for each login.
 *
 * <p>A protocol whose clients bring the credential along does not need it, see
 * {@link AuthenticatorManager#authenticate(AuthenticateRequest, boolean)}.
 */
public interface CredentialExchange {

    /** The address of the client, also if a proxy forwards the connection and tells it. */
    String remoteIp();

    /** Whether the connection is encrypted. */
    boolean isSecure();

    /** Whether a proxy forwards the connection. */
    boolean isProxied();

    /** The certificate of the client, null if it did not send one. */
    X509Certificate clientCertificate();

    /**
     * Gets the password of the client, scrambled the way mysql_native_password does it, so that it can be checked
     * against the digest that Doris stores.
     *
     * @return empty if the login is over, because the client is gone or has been told that it cannot log in
     */
    Optional<AuthenticateRequest> nativePassword(String userName) throws IOException;

    /**
     * Asks the client for its password in clear text.
     *
     * @return empty if the login is over, because the client is gone or has been told that it cannot log in
     */
    Optional<AuthenticateRequest> clearPassword(String userName) throws IOException;

    /** The token that the client sent without being asked, if it did. Sends nothing to the client. */
    Optional<AuthenticateRequest> volunteeredToken(String userName);

    /** Whether the client logs in with a token. It may send it only when it is asked for its password in clear text. */
    boolean offersToken();

    /** Tells the client what the session's state says about the login. */
    void sendOutcome() throws IOException;
}
