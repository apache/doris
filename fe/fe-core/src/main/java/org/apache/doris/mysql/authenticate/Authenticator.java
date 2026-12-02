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

import org.apache.doris.mysql.authenticate.password.PasswordResolver;

import java.io.IOException;

public interface Authenticator {
    AuthenticateResponse authenticate(AuthenticateRequest request) throws IOException;

    boolean canDeal(String qualifiedUser);

    /** Whether this authenticator can consume a request without its MySQL password resolver. */
    default boolean acceptsSingleStepRequest() {
        return false;
    }

    /** Whether the selected authenticator requires a protected connection before resolving credentials. */
    default boolean requiresSecureTransport() {
        return false;
    }

    PasswordResolver getPasswordResolver();
}
