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

package org.apache.doris.filesystem.oss;

import com.aliyun.oss.common.auth.BasicCredentials;
import com.aliyun.oss.common.auth.Credentials;
import com.aliyun.oss.common.auth.CredentialsProvider;
import com.aliyun.oss.common.auth.DefaultCredentials;

import java.util.function.Function;

/**
 * Resolves native OSS SDK environment credentials ({@code OSS_ACCESS_KEY_ID},
 * {@code OSS_ACCESS_KEY_SECRET}, optional {@code OSS_SESSION_TOKEN}) and falls back to
 * anonymous (unsigned) credentials when no complete key pair is present.
 *
 * <p>Never consults AWS environment variables, shared profiles, or instance metadata.
 */
public class OssEnvironmentCredentialsProvider implements CredentialsProvider {
    private static final Credentials ANONYMOUS_CREDENTIALS = new BasicCredentials("", "", null);
    private static final CredentialsProvider ANONYMOUS_PROVIDER =
            new OssEnvironmentCredentialsProvider(key -> null);

    private final Function<String, String> environment;

    public static CredentialsProvider anonymousProvider() {
        return ANONYMOUS_PROVIDER;
    }

    public OssEnvironmentCredentialsProvider() {
        this(System::getenv);
    }

    OssEnvironmentCredentialsProvider(Function<String, String> environment) {
        this.environment = environment;
    }

    @Override
    public void setCredentials(Credentials credentials) {
        // Environment credentials are resolved dynamically on each request.
    }

    @Override
    public Credentials getCredentials() {
        String accessKey = environment.apply("OSS_ACCESS_KEY_ID");
        String secretKey = environment.apply("OSS_ACCESS_KEY_SECRET");
        if (accessKey == null || accessKey.isEmpty() || secretKey == null || secretKey.isEmpty()) {
            return ANONYMOUS_CREDENTIALS;
        }
        String token = environment.apply("OSS_SESSION_TOKEN");
        String securityToken = (token == null || token.isEmpty()) ? null : token;
        return new DefaultCredentials(accessKey, secretKey, securityToken);
    }
}
