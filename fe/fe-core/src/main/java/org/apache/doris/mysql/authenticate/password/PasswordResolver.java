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

package org.apache.doris.mysql.authenticate.password;

import org.apache.doris.mysql.authenticate.AuthenticateRequest;
import org.apache.doris.mysql.authenticate.CredentialExchange;

import java.io.IOException;
import java.util.Optional;

/** Gets the credential that an authenticator needs from the client that is logging in. */
public interface PasswordResolver {
    // TODO(authentication): rename this interface to CredentialResolver after legacy
    // password-only authenticators are migrated.

    /**
     * @return empty if the login is over, because the client is gone or has been told that it cannot log in
     */
    Optional<AuthenticateRequest> resolveAuthenticateRequest(String userName, CredentialExchange exchange)
            throws IOException;
}
