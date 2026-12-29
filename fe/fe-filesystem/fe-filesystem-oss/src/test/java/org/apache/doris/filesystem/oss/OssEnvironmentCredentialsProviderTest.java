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

import com.aliyun.oss.HttpMethod;
import com.aliyun.oss.common.auth.Credentials;
import com.aliyun.oss.common.auth.RequestSigner;
import com.aliyun.oss.common.comm.RequestMessage;
import com.aliyun.oss.common.comm.SignVersion;
import com.aliyun.oss.common.utils.HttpHeaders;
import com.aliyun.oss.internal.OSSHeaders;
import com.aliyun.oss.internal.signer.OSSSignerBase;
import com.aliyun.oss.internal.signer.OSSSignerParams;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;

class OssEnvironmentCredentialsProviderTest {

    @Test
    void readsOssKeysAndOptionalTokenWithoutConsultingAwsEnv() {
        Map<String, String> env = new HashMap<>();
        env.put("OSS_ACCESS_KEY_ID", "oss-ak");
        env.put("OSS_ACCESS_KEY_SECRET", "oss-sk");
        env.put("AWS_ACCESS_KEY_ID", "aws-ak");
        env.put("AWS_SECRET_ACCESS_KEY", "aws-sk");
        env.put("AWS_SESSION_TOKEN", "aws-token");

        OssEnvironmentCredentialsProvider provider = new OssEnvironmentCredentialsProvider(env::get);
        Credentials credentials = provider.getCredentials();
        Assertions.assertEquals("oss-ak", credentials.getAccessKeyId());
        Assertions.assertEquals("oss-sk", credentials.getSecretAccessKey());
        Assertions.assertFalse(credentials.useSecurityToken());
        Assertions.assertNull(credentials.getSecurityToken());

        env.put("OSS_SESSION_TOKEN", "oss-token");
        Credentials withToken = provider.getCredentials();
        Assertions.assertTrue(withToken.useSecurityToken());
        Assertions.assertEquals("oss-token", withToken.getSecurityToken());

        env.put("OSS_SESSION_TOKEN", "");
        Credentials withEmptyToken = provider.getCredentials();
        Assertions.assertFalse(withEmptyToken.useSecurityToken());
        Assertions.assertNull(withEmptyToken.getSecurityToken());
    }

    @Test
    void trimsWhitespaceAndTreatsWhitespaceOnlyEnvValuesAsAbsent() {
        Map<String, String> env = new HashMap<>();
        env.put("OSS_ACCESS_KEY_ID", "   ");
        env.put("OSS_ACCESS_KEY_SECRET", "\t\n");
        env.put("OSS_SESSION_TOKEN", "  ");

        OssEnvironmentCredentialsProvider provider = new OssEnvironmentCredentialsProvider(env::get);
        assertAnonymous(provider.getCredentials());

        env.put("OSS_ACCESS_KEY_ID", "  oss-ak\n");
        env.put("OSS_ACCESS_KEY_SECRET", "\toss-sk\r\n");
        env.put("OSS_SESSION_TOKEN", "   \t  ");
        Credentials trimmedNoToken = provider.getCredentials();
        Assertions.assertEquals("oss-ak", trimmedNoToken.getAccessKeyId());
        Assertions.assertEquals("oss-sk", trimmedNoToken.getSecretAccessKey());
        Assertions.assertFalse(trimmedNoToken.useSecurityToken());
        Assertions.assertNull(trimmedNoToken.getSecurityToken());

        env.put("OSS_SESSION_TOKEN", "  oss-token\n");
        Credentials trimmedWithToken = provider.getCredentials();
        Assertions.assertTrue(trimmedWithToken.useSecurityToken());
        Assertions.assertEquals("oss-token", trimmedWithToken.getSecurityToken());
    }

    @Test
    void missingOrPartialOssKeysFallBackToAnonymousWithoutUsingAwsKeys() {
        Map<String, String> env = new HashMap<>();
        env.put("AWS_ACCESS_KEY_ID", "aws-ak");
        env.put("AWS_SECRET_ACCESS_KEY", "aws-sk");
        env.put("AWS_SESSION_TOKEN", "aws-token");
        env.put("OSS_SESSION_TOKEN", "token-alone");

        OssEnvironmentCredentialsProvider provider = new OssEnvironmentCredentialsProvider(env::get);
        assertAnonymous(provider.getCredentials());

        env.put("OSS_ACCESS_KEY_ID", "oss-ak");
        assertAnonymous(provider.getCredentials());

        env.put("OSS_ACCESS_KEY_SECRET", "");
        assertAnonymous(provider.getCredentials());

        env.put("OSS_ACCESS_KEY_SECRET", "oss-sk");
        Credentials resolved = provider.getCredentials();
        Assertions.assertEquals("oss-ak", resolved.getAccessKeyId());
        Assertions.assertEquals("oss-sk", resolved.getSecretAccessKey());
        Assertions.assertTrue(resolved.useSecurityToken());
        Assertions.assertEquals("token-alone", resolved.getSecurityToken());

        env.remove("OSS_ACCESS_KEY_ID");
        assertAnonymous(provider.getCredentials());
    }

    @Test
    void sdkSignersLeaveAnonymousUnsignedAndSignEnvironmentCredentials() {
        Map<String, String> env = new HashMap<>();
        OssEnvironmentCredentialsProvider provider = new OssEnvironmentCredentialsProvider(env::get);

        for (SignVersion version : new SignVersion[] {SignVersion.V1, SignVersion.V2, SignVersion.V4}) {
            RequestMessage anonymousReq = newRequest();
            sign(version, provider.getCredentials(), anonymousReq);
            Assertions.assertFalse(anonymousReq.getHeaders().containsKey(HttpHeaders.AUTHORIZATION), version.name());
            Assertions.assertFalse(anonymousReq.getHeaders().containsKey(OSSHeaders.OSS_SECURITY_TOKEN),
                    version.name());
        }

        env.put("OSS_ACCESS_KEY_ID", "oss-ak");
        env.put("OSS_ACCESS_KEY_SECRET", "oss-sk");
        for (SignVersion version : new SignVersion[] {SignVersion.V1, SignVersion.V2, SignVersion.V4}) {
            RequestMessage signedReq = newRequest();
            sign(version, provider.getCredentials(), signedReq);
            Assertions.assertTrue(signedReq.getHeaders().containsKey(HttpHeaders.AUTHORIZATION), version.name());
            Assertions.assertTrue(signedReq.getHeaders().get(HttpHeaders.AUTHORIZATION).contains("oss-ak"),
                    version.name());
            Assertions.assertFalse(signedReq.getHeaders().containsKey(OSSHeaders.OSS_SECURITY_TOKEN), version.name());
        }

        env.put("OSS_SESSION_TOKEN", "oss-token");
        for (SignVersion version : new SignVersion[] {SignVersion.V1, SignVersion.V2, SignVersion.V4}) {
            RequestMessage tokenReq = newRequest();
            sign(version, provider.getCredentials(), tokenReq);
            Assertions.assertTrue(tokenReq.getHeaders().containsKey(HttpHeaders.AUTHORIZATION), version.name());
            Assertions.assertEquals("oss-token", tokenReq.getHeaders().get(OSSHeaders.OSS_SECURITY_TOKEN),
                    version.name());
        }
    }

    private static void assertAnonymous(Credentials credentials) {
        Assertions.assertEquals("", credentials.getAccessKeyId());
        Assertions.assertEquals("", credentials.getSecretAccessKey());
        Assertions.assertFalse(credentials.useSecurityToken());
        Assertions.assertNull(credentials.getSecurityToken());
    }

    private static RequestMessage newRequest() {
        RequestMessage request = new RequestMessage("my-bucket", "incoming/orders.csv");
        request.setEndpoint(URI.create("https://oss-cn-beijing.aliyuncs.com"));
        request.setMethod(HttpMethod.GET);
        return request;
    }

    private static void sign(SignVersion version, Credentials credentials, RequestMessage request) {
        OSSSignerParams params = new OSSSignerParams("/my-bucket/incoming/orders.csv", credentials);
        params.setProduct("oss");
        params.setRegion("cn-beijing");
        RequestSigner signer = OSSSignerBase.createRequestSigner(version, params);
        signer.sign(request);
    }
}
