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

package org.apache.doris.datasource.property.metastore;

import org.apache.doris.foundation.property.ConnectorPropertiesUtils;
import org.apache.doris.foundation.property.ConnectorProperty;
import org.apache.doris.foundation.property.ParamRules;

import com.google.common.base.Strings;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProviderChain;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.ContainerCredentialsProvider;
import software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider;
import software.amazon.awssdk.auth.credentials.InstanceProfileCredentialsProvider;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.auth.credentials.SystemPropertyCredentialsProvider;
import software.amazon.awssdk.auth.credentials.WebIdentityTokenFileCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;

import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class AWSGlueMetaStoreBaseProperties {
    @Getter
    @ConnectorProperty(names = {"glue.endpoint", "aws.endpoint", "aws.glue.endpoint"},
            description = "The endpoint of the AWS Glue.")
    protected String glueEndpoint = "";

    @ConnectorProperty(names = {"glue.region", "aws.region", "aws.glue.region"},
            description = "The region of the AWS Glue. "
                    + "If not set, it will use the default region configured in the AWS SDK or environment variables."
    )
    @Getter
    protected String glueRegion = "";

    /**
     * AWS credentials.
     */
    @ConnectorProperty(names = {"client.credentials-provider"},
            description = "The class name of the credentials provider for AWS Glue.",
            supported = false)
    protected String credentialsProviderClass = "com.amazonaws.auth.DefaultAWSCredentialsProviderChain";

    @ConnectorProperty(names = {"glue.access_key",
            "aws.glue.access-key", "client.credentials-provider.glue.access_key"},
            description = "The access key of the AWS Glue.")
    protected String glueAccessKey = "";

    @ConnectorProperty(names = {"glue.secret_key",
            "aws.glue.secret-key", "client.credentials-provider.glue.secret_key"},
            sensitive = true,
            description = "The secret key of the AWS Glue.")
    protected String glueSecretKey = "";

    @ConnectorProperty(names = {"aws.glue.session-token", "client.credentials-provider.glue.session_token",
            "glue.session_token"}, sensitive = true,
            description = "The session token of the AWS Glue.")
    protected String glueSessionToken = "";

    @ConnectorProperty(names = {"glue.role_arn"},
            description = "The IAM role the AWS Glue.")
    protected String glueIAMRole = "";

    @ConnectorProperty(names = {"glue.external_id"},
            description = "The external id of the AWS Glue.")
    protected String glueExternalId = "";

    public static AWSGlueMetaStoreBaseProperties of(Map<String, String> properties) {
        AWSGlueMetaStoreBaseProperties propertiesObj = new AWSGlueMetaStoreBaseProperties();
        ConnectorPropertiesUtils.bindConnectorProperties(propertiesObj, properties);
        propertiesObj.checkAndInit();
        return propertiesObj;
    }

    /**
     * The pattern of the AWS Glue endpoint.
     * FYI: https://docs.aws.amazon.com/general/latest/gr/glue.html#glue_region
     * eg:
     * glue.us-east-1.amazonaws.com↳
     * <p>
     * glue-fips.us-east-1.api.aws
     * <p>
     * glue-fips.us-east-1.amazonaws.com
     * <p>
     * glue.us-east-1.api.aws
     */
    private static final Pattern ENDPOINT_PATTERN = Pattern.compile(
            "^(?:https?://)?(?:glue|glue-fips)\\.([a-z0-9-]+)\\.(?:api\\.aws|amazonaws\\.com)$"
    );

    private ParamRules buildRules() {

        return new ParamRules().requireTogether(new String[]{glueAccessKey, glueSecretKey},
                        "glue.access_key and glue.secret_key must be set together")
                .require(glueEndpoint, "glue.endpoint must be set")
                .check(() -> StringUtils.isNotBlank(glueEndpoint) && !glueEndpoint.startsWith("https://"),
                        "glue.endpoint must use https protocol,please set glue.endpoint to https://...");
    }

    private void checkAndInit() {
        buildRules().validate();
        if (StringUtils.isNotBlank(glueRegion) && StringUtils.isNotBlank(glueEndpoint)) {
            return;
        }
        // glue region is not set, try to extract from endpoint
        Matcher matcher = ENDPOINT_PATTERN.matcher(glueEndpoint.toLowerCase());
        if (matcher.matches()) {
            this.glueRegion = extractRegionFromEndpoint(matcher);
        }
        if (StringUtils.isBlank(glueRegion)) {
            //follow aws sdk default region
            glueRegion = "us-east-1";
        }
    }

    /**
     * Validate that at least one Glue credential (an access key or an IAM role) is explicitly provided.
     *
     * Purpose: Some catalog implementations (for example, Iceberg) do not support obtaining credentials
     * from the default credential chain (instance metadata, environment variables, etc.). In addition,
     * the configuration or UI may only expose two options: {@code glue.access_key} and {@code glue.role_arn}.
     * In such cases, at least one of these must be explicitly set. If neither is provided, an
     * {@link IllegalArgumentException} is thrown to prompt the user to complete the configuration.
     */
    protected void requireExplicitGlueCredentials() {
        if (StringUtils.isNotBlank(glueAccessKey) || StringUtils.isNotBlank(glueIAMRole)) {
            return;
        }
        throw new IllegalArgumentException("At least one of glue.access_key or glue.role_arn must be set");
    }

    private String extractRegionFromEndpoint(Matcher matcher) {
        for (int i = 1; i <= matcher.groupCount(); i++) {
            String group = matcher.group(i);
            if (StringUtils.isNotBlank(group)) {
                return group;
            }
        }
        throw new IllegalArgumentException("Could not extract region from endpoint: " + glueEndpoint);
    }

    /**
     * Build AWS credentials provider for Glue client.
     *
     * @return AwsCredentialsProvider
     */
    public AwsCredentialsProvider getAwsCredentialsProvider() {
        // If access key is configured, use it
        if (StringUtils.isNotBlank(glueAccessKey) && StringUtils.isNotBlank(glueSecretKey)) {
            if (Strings.isNullOrEmpty(glueSessionToken)) {
                return StaticCredentialsProvider.create(AwsBasicCredentials.create(glueAccessKey, glueSecretKey));
            } else {
                return StaticCredentialsProvider.create(AwsSessionCredentials.create(glueAccessKey, glueSecretKey,
                        glueSessionToken));
            }
        }
        // If IAM role is configured, use STS AssumeRole
        if (StringUtils.isNotBlank(glueIAMRole)) {
            StsClient stsClient = StsClient.builder()
                    .region(Region.of(glueRegion))
                    .credentialsProvider(AwsCredentialsProviderChain.of(
                            WebIdentityTokenFileCredentialsProvider.create(),
                            ContainerCredentialsProvider.create(),
                            InstanceProfileCredentialsProvider.create(),
                            SystemPropertyCredentialsProvider.create(),
                            EnvironmentVariableCredentialsProvider.create(),
                            ProfileCredentialsProvider.create()))
                    .build();

            return StsAssumeRoleCredentialsProvider.builder()
                    .stsClient(stsClient)
                    .refreshRequest(builder -> {
                        builder.roleArn(glueIAMRole).roleSessionName("aws-glue-java-fe");
                        if (StringUtils.isNotBlank(glueExternalId)) {
                            builder.externalId(glueExternalId);
                        }
                    }).build();
        }

        return AwsCredentialsProviderChain.of(
                WebIdentityTokenFileCredentialsProvider.create(),
                ContainerCredentialsProvider.create(),
                InstanceProfileCredentialsProvider.create(),
                SystemPropertyCredentialsProvider.create(),
                EnvironmentVariableCredentialsProvider.create(),
                ProfileCredentialsProvider.create());
    }
}


