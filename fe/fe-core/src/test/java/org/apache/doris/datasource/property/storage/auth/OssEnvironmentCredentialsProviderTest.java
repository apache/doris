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

package org.apache.doris.datasource.property.storage.auth;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;

import java.util.HashMap;
import java.util.Map;

public class OssEnvironmentCredentialsProviderTest {

    @Test
    public void testResolvesTrimmedEnvKeysAndOptionalSessionToken() {
        Map<String, String> env = new HashMap<>();
        env.put("OSS_ACCESS_KEY_ID", "  oss-ak\n");
        env.put("OSS_ACCESS_KEY_SECRET", "\toss-sk\r\n");
        env.put("OSS_SESSION_TOKEN", "   \t ");
        env.put("AWS_SESSION_TOKEN", "aws-token-should-be-ignored");

        OssEnvironmentCredentialsProvider provider = new OssEnvironmentCredentialsProvider(env::get);
        AwsCredentials creds = provider.resolveCredentials();
        Assertions.assertEquals("oss-ak", creds.accessKeyId());
        Assertions.assertEquals("oss-sk", creds.secretAccessKey());
        Assertions.assertFalse(creds instanceof AwsSessionCredentials);

        env.put("OSS_SESSION_TOKEN", "  oss-token\n");
        AwsCredentials sessionCreds = provider.resolveCredentials();
        Assertions.assertInstanceOf(AwsSessionCredentials.class, sessionCreds);
        Assertions.assertEquals("oss-ak", sessionCreds.accessKeyId());
        Assertions.assertEquals("oss-sk", sessionCreds.secretAccessKey());
        Assertions.assertEquals("oss-token", ((AwsSessionCredentials) sessionCreds).sessionToken());
    }

    @Test
    public void testFallsBackToAnonymousWhenMissingPartialOrBlankAndIgnoresAwsEnv() {
        Map<String, String> env = new HashMap<>();
        env.put("AWS_ACCESS_KEY_ID", "aws-ak");
        env.put("AWS_SECRET_ACCESS_KEY", "aws-sk");
        env.put("AWS_SESSION_TOKEN", "aws-token");

        OssEnvironmentCredentialsProvider provider = new OssEnvironmentCredentialsProvider(env::get);
        assertAnonymous(provider.resolveCredentials());

        env.put("OSS_ACCESS_KEY_ID", "   ");
        env.put("OSS_ACCESS_KEY_SECRET", "\t\n");
        assertAnonymous(provider.resolveCredentials());

        env.put("OSS_ACCESS_KEY_ID", "oss-ak");
        assertAnonymous(provider.resolveCredentials());

        env.put("OSS_ACCESS_KEY_SECRET", "");
        assertAnonymous(provider.resolveCredentials());

        env.put("OSS_ACCESS_KEY_SECRET", "oss-sk");
        AwsCredentials resolved = provider.resolveCredentials();
        Assertions.assertEquals("oss-ak", resolved.accessKeyId());
        Assertions.assertEquals("oss-sk", resolved.secretAccessKey());
        Assertions.assertFalse(resolved instanceof AwsSessionCredentials);

        env.remove("OSS_ACCESS_KEY_ID");
        assertAnonymous(provider.resolveCredentials());
    }

    private static void assertAnonymous(AwsCredentials creds) {
        Assertions.assertNull(creds.accessKeyId());
        Assertions.assertNull(creds.secretAccessKey());
        Assertions.assertFalse(creds instanceof AwsSessionCredentials);
    }
}
