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

package org.apache.doris.regression

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import static org.junit.jupiter.api.Assertions.assertEquals
import static org.junit.jupiter.api.Assertions.assertThrows

class StorageConfigTest {
    @TempDir
    File configDirectory

    @Test
    void storageEndpointsPreserveExplicitSchemes() {
        assertEquals("https://s3.example.test", StorageConfig.endpointUrl("s3.example.test"))
        assertEquals("https://s3.example.test", StorageConfig.endpointUrl("https://s3.example.test/"))
        assertEquals("http://localhost:9000", StorageConfig.endpointUrl("http://localhost:9000"))
    }

    @Test
    void fixtureUrlsUseContainerPathsForAzureAndVirtualHostsForS3() {
        assertEquals("https://example.blob.core.windows.net/fixtures",
                StorageConfig.fixtureUrl("Azure", "fixtures", "https://example.blob.core.windows.net/", "https"))
        assertEquals("https://fixtures.s3.example.test",
                StorageConfig.fixtureUrl("S3", "fixtures", "s3.example.test", "https"))
        assertEquals("https://fixtures.s3.example.test",
                StorageConfig.fixtureUrl("S3", "fixtures", "https://s3.example.test/", "http"))
        assertEquals("http://fixtures.s3.example.test",
                StorageConfig.fixtureUrl("S3", "fixtures", "s3.example.test", "http"))
    }

    @Test
    void awsFixtureSettingsAreAvailableWhenLoadedFromConf() {
        File conf = new File(configDirectory, "regression-conf.groovy")
        File custom = new File(configDirectory, "regression-conf-custom.groovy")
        conf.text = "awsRegion = 'us-east-1'"
        custom.text = """
            awsBucket = "aws-fixture"
            awsEndpoint = "s3.example.test"
            awsRegion = "us-west-2"
            awsAccessKey = "aws-access"
            awsSecretKey = "aws-secret"
        """

        def loadConfig = {
            Config.fromCommandLine(ConfigOptions.initCommands(["-cf", conf.path] as String[]))
        }
        def direct = loadConfig()
        assertEquals("aws-fixture", direct.otherConfigs.get("awsBucket"))
        assertEquals("aws-access", direct.otherConfigs.get("awsAccessKey"))

        custom.append('\nfixtureStorageProvider = "aws"\n')
        def selected = loadConfig()
        assertEquals("aws", selected.s3Source)
        assertEquals("S3", selected.otherConfigs.get("s3Provider"))
        assertEquals("aws-fixture", selected.awsBucket)
        assertEquals("s3.example.test", selected.awsEndpoint)
        assertEquals("us-west-2", selected.awsRegion)
        assertEquals("aws-access", selected.awsAccessKey)
        assertEquals("aws-secret", selected.awsSecretKey)
        assertEquals(selected.awsBucket, selected.otherConfigs.get("s3BucketName"))
        assertEquals(selected.awsEndpoint, selected.otherConfigs.get("s3Endpoint"))
        assertEquals(selected.awsRegion, selected.otherConfigs.get("s3Region"))
        assertEquals(selected.awsAccessKey, selected.otherConfigs.get("ak"))
        assertEquals(selected.awsSecretKey, selected.otherConfigs.get("sk"))
    }

    @Test
    void canonicalFixtureProviderUsesItsCompleteConfiguration() {
        def config = new Config()
        config.s3Source = "aws"
        config.otherConfigs.putAll([
            fixtureStorageProvider: "oss",
            ossBucket: "fixture-bucket", ossEndpoint: "oss.example.test", ossRegion: "cn-beijing",
            ossAccessKey: "oss-access", ossSecretKey: "oss-secret",
            ak: "other-access", sk: "other-secret",
            awsAccessKey: "aws-access", awsSecretKey: "aws-secret",
        ])

        Config.fillDefaultConfig(config)

        assertEquals("aliyun", config.s3Source)
        assertEquals("OSS", config.otherConfigs.get("s3Provider"))
        assertEquals("fixture-bucket", config.otherConfigs.get("s3BucketName"))
        assertEquals("oss.example.test", config.otherConfigs.get("s3Endpoint"))
        assertEquals("cn-beijing", config.otherConfigs.get("s3Region"))
        assertEquals("oss-access", config.otherConfigs.get("ak"))
        assertEquals("oss-secret", config.otherConfigs.get("sk"))
        assertEquals("aws-access", config.otherConfigs.get("awsAccessKey"))
    }

    @Test
    void azureFixturesUseTheBlobEndpointAndAccountKey() {
        def config = new Config()
        config.otherConfigs.putAll([
            fixtureStorageProvider: "azure",
            azureContainer: "fixtures", azureBlobEndpoint: "https://blob.example.test",
            azureDfsEndpoint: "dfs.example.test", azureRegion: "east",
            azureAccountName: "azure-account", azureAccountKey: "azure-key",
        ])

        Config.fillDefaultConfig(config)

        assertEquals("azure", config.s3Source)
        assertEquals("Azure", config.otherConfigs.get("s3Provider"))
        assertEquals("fixtures", config.otherConfigs.get("s3BucketName"))
        assertEquals("https://blob.example.test", config.otherConfigs.get("s3Endpoint"))
        assertEquals("azure-account", config.otherConfigs.get("ak"))
        assertEquals("azure-key", config.otherConfigs.get("sk"))
    }

    @Test
    void configuredGenericFixtureCredentialsAreIndependentWithoutTheSelector() {
        def config = new Config()
        config.s3Source = "tencent"
        config.otherConfigs.putAll([
            cosBucket: "cos-fixture", cosAccessKey: "provider-access", ak: "fixture-access",
        ])

        Config.fillDefaultConfig(config)

        assertEquals("cos-fixture", config.otherConfigs.get("s3BucketName"))
        assertEquals("fixture-access", config.otherConfigs.get("ak"))
    }

    @Test
    void explicitProviderReportsMissingCredentialsByName() {
        def config = new Config()
        config.otherConfigs.putAll([
            fixtureStorageProvider: "gcs", gcsBucket: "test-bucket",
            gcsEndpoint: "gcs.example.test", gcsRegion: "us-central1", gcsAccessKey: "gcs-access",
        ])
        def error = assertThrows(IllegalArgumentException.class, { Config.fillDefaultConfig(config) })
        assertEquals("Missing regression config: gcsSecretKey", error.message)
    }
}
