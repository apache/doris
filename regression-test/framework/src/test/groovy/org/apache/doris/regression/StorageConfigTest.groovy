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
import static org.junit.jupiter.api.Assertions.assertNull
import static org.junit.jupiter.api.Assertions.assertThrows

class StorageConfigTest {
    @TempDir
    File configDirectory

    @Test
    void publicObjectStoresRequireVirtualHostedStyle() {
        assertEquals(true, StorageConfig.requiresVirtualHostedStyle("OBS"))
        assertEquals(true, StorageConfig.requiresVirtualHostedStyle(" obs "))
        assertEquals(true, StorageConfig.requiresVirtualHostedStyle("OSS"))
        assertEquals(false, StorageConfig.requiresVirtualHostedStyle("S3"))
        assertEquals(true, StorageConfig.requiresVirtualHostedStyle("COS"))
        assertEquals(true, StorageConfig.requiresVirtualHostedStyle(" cos "))
    }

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
    void explicitHttpTestsKeepHostAndPortOnly() {
        assertEquals("cos.example.test:443", StorageConfig.endpointAuthority("https://cos.example.test:443/"))
        assertEquals("s3.example.test:9000", StorageConfig.endpointAuthority("s3.example.test:9000"))
        assertThrows(IllegalArgumentException) { StorageConfig.endpointAuthority("https://s3.example.test/bucket") }
        assertEquals("https://fixtures.s3.example.test:443",
                StorageConfig.fixtureUrl("S3", "fixtures", "https://s3.example.test:443/", "http"))
    }

    @Test
    void ossTvfInfersOnlyRegionalHostsWithoutPorts() {
        assertEquals("", StorageConfig.ossTvfEndpointKey("oss-cn-beijing.aliyuncs.com"))
        assertEquals("", StorageConfig.ossTvfEndpointKey("oss-cn-beijing-internal.aliyuncs.com"))
        assertEquals("s3.endpoint", StorageConfig.ossTvfEndpointKey("oss-cn-beijing.aliyuncs.com:443"))
        assertEquals("s3.endpoint", StorageConfig.ossTvfEndpointKey("storage.example.test:9000"))
        assertEquals("s3.endpoint", StorageConfig.ossTvfEndpointKey("storage.example.test"))
    }

    @Test
    void awsTvfPreservesEndpointAndDottedBucket() {
        assertEquals("", StorageConfig.awsTvfEndpointKey("s3.us-east-1.amazonaws.com", "us-east-1"))
        assertEquals("s3.endpoint", StorageConfig.awsTvfEndpointKey("https://s3.cn-north-1.amazonaws.com.cn", "cn-north-1"))
        assertEquals("s3.endpoint", StorageConfig.awsTvfEndpointKey("https://s3.ap-east-1.amazonaws.com:443", "ap-east-1"))
        assertEquals("https://s3.us-east-1.amazonaws.com/logs.prod",
                StorageConfig.fixtureUrl("S3", "logs.prod", "https://s3.us-east-1.amazonaws.com", "http", true))
    }

    @Test
    void cosEndpointIsNormalizedBeforeFixtureSelection() {
        File conf = new File(configDirectory, "regression-conf.groovy")
        conf.text = """
            fixtureStorageProvider = "cos"
            cosRegion = "ap-beijing"
            cosEndpoint = "https://cos.ap-beijing.myqcloud.com:443/"
            cosBucket = "fixtures-1234567890"
            cosAccessKey = "test-access"
            cosSecretKey = "test-secret"
            awsEndpoint = "https://s3.ap-east-1.amazonaws.com:443"
        """
        def settings = Config.parseCommandLine(ConfigOptions.initCommands(["-cf", conf.path] as String[])).otherConfigs
        assertEquals("https://cos.ap-beijing.myqcloud.com", settings.cosEndpoint)
        assertEquals(settings.cosEndpoint, settings.s3Endpoint)
        assertEquals("https://s3.ap-east-1.amazonaws.com:443", settings.awsEndpoint)
        settings.cosEndpoint = "http://cos.example.test:9000/"
        StorageConfig.normalizeCosEndpoint(settings)
        assertEquals("http://cos.example.test:9000", settings.cosEndpoint)
    }

    @Test
    void legacyAzureProfileMigratesToTheAccountEndpoint() {
        File conf = new File(configDirectory, "regression-conf.groovy")
        conf.text = """
            s3Provider = "Azure"
            s3Endpoint = "azure-endpoint"
            s3BucketName = "fixtures"
            s3Region = "east"
            ak = "acct"
            sk = "test-key"
        """
        def settings = Config.parseCommandLine(ConfigOptions.initCommands(["-cf", conf.path] as String[])).otherConfigs
        assertEquals("https://acct.blob.core.windows.net", settings.get("s3Endpoint"))
        assertEquals("https://acct.blob.core.windows.net/fixtures", StorageConfig.fixtureUrl(
                settings.get("s3Provider"), settings.get("s3BucketName"), settings.get("s3Endpoint"), "http"))
    }

    @Test
    void smokeChecksTheSelectedProviderAfterCommandLineOverrides() {
        File conf = new File(configDirectory, "regression-conf.groovy")
        conf.text = """
            isSmokeTest = true
            feCloudHttpAddress = "127.0.0.1:8876"
            fixtureStorageProvider = "aws"
            awsBucket = "fixtures"
            awsEndpoint = "https://s3.ap-east-1.amazonaws.com:443"
            awsRegion = "ap-east-1"
            awsAccessKey = "test-access"
        """
        def config = Config.parseCommandLine(ConfigOptions.initCommands(
                ["-cf", conf.path, "-conf", "awsSecretKey=test-secret"] as String[]))
        assertEquals(true, config.isSmokeTest)
        assertEquals("ap-east-1", config.otherConfigs.get("s3Region"))
        assertEquals("test-secret", config.otherConfigs.get("sk"))

        conf.text = 'isSmokeTest = true\nfeCloudHttpAddress = "127.0.0.1:8876"'
        def failure = assertThrows(IllegalStateException) {
            Config.parseCommandLine(ConfigOptions.initCommands(["-cf", conf.path] as String[]))
        }
        assertEquals("cloud smoke conf err, plz check s3RegionConf", failure.message)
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
            Config.parseCommandLine(ConfigOptions.initCommands(["-cf", conf.path] as String[]))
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
    void fixtureSessionTokenFollowsTheOriginalKeyPair() {
        def properties = new Properties()
        properties.putAll([
            ak: "access", sk: "secret", s3SessionToken: "session",
            awsBucket: "fixtures", awsEndpoint: "s3.example.test", awsRegion: "us-west-2",
            awsAccessKey: "access", awsSecretKey: "secret",
        ])
        StorageConfig.selectFixtureProvider(properties)
        assertEquals("session", properties.getProperty("s3SessionToken"))

        properties.setProperty("fixtureStorageProvider", "aws")
        StorageConfig.selectFixtureProvider(properties)
        assertEquals("session", properties.getProperty("s3SessionToken"))

        ["awsAccessKey", "awsSecretKey"].each { key ->
            def changed = properties.clone()
            changed.setProperty(key, "changed")
            StorageConfig.selectFixtureProvider(changed)
            assertNull(changed.getProperty("s3SessionToken"))
        }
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
