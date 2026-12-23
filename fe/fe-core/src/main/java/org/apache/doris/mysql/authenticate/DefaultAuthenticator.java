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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authentication.CredentialType;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.AuthenticationException;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.mysql.authenticate.password.ClearPassword;
import org.apache.doris.mysql.authenticate.password.NativePassword;
import org.apache.doris.mysql.authenticate.password.NativePasswordResolver;
import org.apache.doris.mysql.authenticate.password.Password;
import org.apache.doris.mysql.authenticate.password.PasswordResolver;
import org.apache.doris.mysql.privilege.AuthenticationProtocol;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.Lists;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.List;

public class DefaultAuthenticator implements Authenticator {
    private static final Logger LOG = LogManager.getLogger(DefaultAuthenticator.class);
    private PasswordResolver passwordResolver;

    public DefaultAuthenticator() {
        this.passwordResolver = new NativePasswordResolver();
    }

    @Override
    public AuthenticateResponse authenticate(AuthenticateRequest request) throws IOException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("user:{} start to default authenticate.", request.getUserName());
        }
        Password password = request.getPassword();
        List<UserIdentity> currentUserIdentity = Lists.newArrayList();
        AuthenticationProtocol protocol = AuthenticationProtocol.MYSQL;
        if (Boolean.TRUE.equals(request.getProperties().get("proxyProtocol"))) {
            protocol = AuthenticationProtocol.PROXIED_MYSQL;
        }
        boolean passwordResetRequired;
        try {
            if (CredentialType.CLEAR_TEXT_PASSWORD.equals(request.getCredentialType())
                    && password instanceof ClearPassword) {
                checkPlainPassword(request, (ClearPassword) password, currentUserIdentity);
                passwordResetRequired = false;
            } else if (password instanceof NativePassword) {
                passwordResetRequired = checkNativePassword(
                        request, (NativePassword) password, currentUserIdentity, protocol);
            } else {
                return AuthenticateResponse.failedResponse;
            }
        } catch (AuthenticationException e) {
            if (ConnectContext.get() == null) {
                // Single-step protocols have no MySQL QueryState. Only log the server's error code.
                LOG.warn("Local password authentication refused from '{}': {}",
                        request.getRemoteIp(), e.errorCode);
            } else {
                ErrorReport.report(e.errorCode, e.msgs);
            }
            return AuthenticateResponse.failedResponse;
        }
        AuthenticateResponse response = new AuthenticateResponse(true, currentUserIdentity.get(0));
        response.setPasswordResetRequired(passwordResetRequired);
        return response;
    }

    private void checkPlainPassword(AuthenticateRequest request, ClearPassword clearPassword,
            List<UserIdentity> currentUserIdentity) throws AuthenticationException {
        if (request.getUserIdentity() != null) {
            Env.getCurrentEnv().getAuth().checkPlainPasswordForUserIdentity(request.getUserIdentity(),
                    clearPassword.getPassword(), currentUserIdentity);
        } else {
            Env.getCurrentEnv().getAuth().checkLocalPlainPassword(request.getUserName(), request.getRemoteIp(),
                    clearPassword.getPassword(), currentUserIdentity);
        }
    }

    private boolean checkNativePassword(AuthenticateRequest request, NativePassword nativePassword,
            List<UserIdentity> currentUserIdentity, AuthenticationProtocol protocol) throws AuthenticationException {
        if (request.getUserIdentity() != null) {
            return Env.getCurrentEnv().getAuth().checkPasswordForUserIdentity(request.getUserIdentity(),
                    request.getRemoteIp(), nativePassword.getRemotePasswd(), nativePassword.getRandomString(),
                    currentUserIdentity, protocol);
        }
        return Env.getCurrentEnv().getAuth().checkPassword(request.getUserName(), request.getRemoteIp(),
                nativePassword.getRemotePasswd(), nativePassword.getRandomString(), currentUserIdentity, protocol);
    }

    @Override
    public boolean acceptsSingleStepRequest() {
        return true;
    }

    @Override
    public boolean canDeal(String qualifiedUser) {
        return true;
    }

    @Override
    public PasswordResolver getPasswordResolver() {
        return passwordResolver;
    }
}
