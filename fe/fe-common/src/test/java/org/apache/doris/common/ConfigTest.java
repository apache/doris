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

package org.apache.doris.common;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.jupiter.api.Assertions;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class ConfigTest {
    private static final String[] EXTERNAL_SCAN_SCHEDULER_CONFIGS = {
            "external_scan_split_threads", "external_scan_metadata_threads", "external_scan_task_queue_capacity"
    };

    @BeforeClass
    public static void setUp() throws Exception {
        Config config = new Config();
        // create an empty config file to initialize Config
        Path tempFile = Files.createTempFile("fe_ut_", ".conf");
        tempFile.toFile().deleteOnExit();
        config.init(tempFile.toAbsolutePath().toString());
    }

    // A sensitive config (fe_meta_auth_token) must never be dumped in plaintext by any config
    // API: both Config.dump() and ConfigBase.getConfigInfo() return the mask instead of the value.
    @Test
    public void testSensitiveConfigIsMaskedWhenSet() {
        String old = Config.fe_meta_auth_token;
        try {
            Config.fe_meta_auth_token = "super-secret-token";

            Map<String, String> dumped = ConfigBase.dump();
            Assert.assertEquals(ConfigBase.SENSITIVE_CONF_MASK, dumped.get("fe_meta_auth_token"));

            String value = configInfoValue("fe_meta_auth_token");
            Assert.assertEquals(ConfigBase.SENSITIVE_CONF_MASK, value);
        } finally {
            Config.fe_meta_auth_token = old;
        }
    }

    // The legacy cluster secret auth_token is also marked sensitive, so it is masked by every
    // config dump API too (it leaks through /rest/v1/config/fe otherwise).
    @Test
    public void testAuthTokenIsMaskedWhenSet() {
        String old = Config.auth_token;
        try {
            Config.auth_token = "super-secret-auth-token";

            Assert.assertEquals(ConfigBase.SENSITIVE_CONF_MASK, ConfigBase.dump().get("auth_token"));
            Assert.assertEquals(ConfigBase.SENSITIVE_CONF_MASK, configInfoValue("auth_token"));
        } finally {
            Config.auth_token = old;
        }
    }

    // An empty sensitive config is left as-is (no secret to hide), so "unset" stays visible.
    @Test
    public void testEmptySensitiveConfigIsNotMasked() {
        String old = Config.fe_meta_auth_token;
        try {
            Config.fe_meta_auth_token = "";

            Assert.assertEquals("", ConfigBase.dump().get("fe_meta_auth_token"));
            Assert.assertEquals("", configInfoValue("fe_meta_auth_token"));
        } finally {
            Config.fe_meta_auth_token = old;
        }
    }

    private static String configInfoValue(String key) {
        for (List<String> row : ConfigBase.getConfigInfo(null)) {
            if (row.get(0).equals(key)) {
                return row.get(1);
            }
        }
        throw new IllegalStateException("config not found: " + key);
    }

    // ADMIN SET FRONTEND CONFIG and /api/_set_config both change a config through setMutableConfig, and persist it
    // only when that succeeds. With query_audit_always_on, a value weaker than the default must fail there.
    @Test
    public void testQueryAuditAlwaysOnRejectsWeakerAuditConfigs() throws ConfigException {
        boolean alwaysOn = Config.query_audit_always_on;
        int queueSize = Config.audit_event_log_queue_size;
        int timeout = Config.query_audit_log_timeout_ms;
        int dispatcherInterval = Config.workload_runtime_status_thread_interval_ms;
        try {
            Config.query_audit_always_on = true;
            ConfigException error = Assertions.assertThrows(ConfigException.class,
                    () -> ConfigBase.setMutableConfig("audit_event_log_queue_size", "0"));
            Assertions.assertTrue(error.getMessage().contains("can't be set to '0' because query_audit_always_on "
                    + "is enabled, the value must be at least 250000"), error.getMessage());
            Assertions.assertEquals(queueSize, Config.audit_event_log_queue_size);
            ConfigBase.setMutableConfig("audit_event_log_queue_size", "300000");
            Assertions.assertEquals(300000, Config.audit_event_log_queue_size);

            Assertions.assertThrows(ConfigException.class,
                    () -> ConfigBase.setMutableConfig("query_audit_log_timeout_ms", "100000"));
            Assertions.assertEquals(timeout, Config.query_audit_log_timeout_ms);
            ConfigBase.setMutableConfig("query_audit_log_timeout_ms", "1000");
            Assertions.assertEquals(1000, Config.query_audit_log_timeout_ms);

            Assertions.assertThrows(ConfigException.class,
                    () -> ConfigBase.setMutableConfig("workload_runtime_status_thread_interval_ms", "0"));
            Assertions.assertEquals(dispatcherInterval, Config.workload_runtime_status_thread_interval_ms);
            ConfigBase.setMutableConfig("workload_runtime_status_thread_interval_ms", "1");
            Assertions.assertEquals(1, Config.workload_runtime_status_thread_interval_ms);

            // The switch itself changes only on disk.
            ConfigException notMutable = Assertions.assertThrows(ConfigException.class,
                    () -> ConfigBase.setMutableConfig("query_audit_always_on", "false"));
            Assertions.assertTrue(notMutable.getMessage().contains("is not mutable"), notMutable.getMessage());
            Assertions.assertTrue(Config.query_audit_always_on);

            Config.query_audit_always_on = false;
            ConfigBase.setMutableConfig("audit_event_log_queue_size", "0");
            Assertions.assertEquals(0, Config.audit_event_log_queue_size);
        } finally {
            Config.query_audit_always_on = alwaysOn;
            Config.audit_event_log_queue_size = queueSize;
            Config.query_audit_log_timeout_ms = timeout;
            Config.workload_runtime_status_thread_interval_ms = dispatcherInterval;
        }
    }

    @Test
    public void testResetPersistKeepsStartupAuditOptIn() throws Exception {
        boolean previous = Config.query_audit_always_on;
        long previousSlowLogMs = Config.qe_slow_log_ms;
        Field customConfFile = ConfigBase.class.getDeclaredField("customConfFile");
        customConfFile.setAccessible(true);
        Object oldCustomFile = customConfFile.get(null);
        Field lastPolicy = ConfigBase.class.getDeclaredField("lastReadableCustomAuditPolicy");
        lastPolicy.setAccessible(true);
        Object oldPolicy = lastPolicy.get(null);
        try {
            Config config = new Config();
            Path custom = Files.createTempFile("doris-audit-policy", ".conf");
            custom.toFile().deleteOnExit();
            Files.write(custom, "query_audit_always_on=true\nqe_slow_log_ms=1000\n"
                    .getBytes(StandardCharsets.UTF_8));
            config.initCustom(custom.toString());
            ConfigBase.persistConfig(Collections.singletonMap("qe_slow_log_ms", "2000"), true);
            Config.query_audit_always_on = false;
            config.initCustom(custom.toString());
            Assertions.assertTrue(Config.query_audit_always_on);
            Assertions.assertEquals(2000, Config.qe_slow_log_ms);

            // An operator can request a reset to repair a damaged overlay after the FE starts.
            Files.write(custom, ("invalid=\\" + "uZZZZ\n").getBytes(StandardCharsets.UTF_8));
            ConfigBase.persistConfig(Collections.singletonMap("qe_slow_log_ms", "3000"), true);
            Config.query_audit_always_on = false;
            config.initCustom(custom.toString());
            Assertions.assertTrue(Config.query_audit_always_on);
            Assertions.assertEquals(3000, Config.qe_slow_log_ms);
        } finally {
            Config.query_audit_always_on = previous;
            Config.qe_slow_log_ms = previousSlowLogMs;
            customConfFile.set(null, oldCustomFile);
            lastPolicy.set(null, oldPolicy);
        }
    }

    @Test
    public void testOptionsConfigAcceptsItsOptionsOnly() throws ConfigException {
        String original = Config.mysql_caching_sha2_password_clients;
        try {
            ConfigBase.setMutableConfig("mysql_caching_sha2_password_clients", "ALL");
            Assertions.assertEquals("all", Config.mysql_caching_sha2_password_clients);
            Assertions.assertThrows(ConfigException.class,
                    () -> ConfigBase.setMutableConfig("mysql_caching_sha2_password_clients", "bogus"));
            Assertions.assertEquals("all", Config.mysql_caching_sha2_password_clients);
        } finally {
            Config.mysql_caching_sha2_password_clients = original;
        }
    }

    @Test
    public void testOptionsConfigIsValidatedDuringStartup() throws Exception {
        String original = Config.mysql_caching_sha2_password_clients;
        int originalInterval = Config.cloud_warm_up_job_scheduler_interval_millisecond;
        try {
            Config config = new Config();
            Path file = configFile("mysql_caching_sha2_password_clients= ALL \n"
                    + "cloud_warm_up_job_scheduler_interval_millisecond=0\n");
            config.init(file.toString());
            Assertions.assertEquals("all", Config.mysql_caching_sha2_password_clients);
            // This unrelated callback rejects zero at runtime; startup must not dispatch it.
            Assertions.assertEquals(0, Config.cloud_warm_up_job_scheduler_interval_millisecond);
            config.init(configFile("").toString());
            Assertions.assertEquals("all", Config.mysql_caching_sha2_password_clients);
            for (String value : new String[] {"nnoe", "", " "}) {
                IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                        () -> config.init(configFile("mysql_caching_sha2_password_clients=" + value + "\n")
                                .toString()));
                Assertions.assertInstanceOf(ConfigException.class, error.getCause());
                Assertions.assertEquals("all", Config.mysql_caching_sha2_password_clients);
            }
        } finally {
            Config.mysql_caching_sha2_password_clients = original;
            Config.cloud_warm_up_job_scheduler_interval_millisecond = originalInterval;
        }
    }

    @Test
    public void testOptionsConfigIsValidatedInCustomStartupFile() throws Exception {
        String original = Config.mysql_caching_sha2_password_clients;
        try {
            Config config = new Config();
            config.init(configFile("mysql_caching_sha2_password_clients=auto\n").toString());
            Path custom = configFile("mysql_caching_sha2_password_clients= NONE \n");
            config.initCustom(custom.toString());
            Assertions.assertEquals("none", Config.mysql_caching_sha2_password_clients);
            Files.writeString(custom, "mysql_caching_sha2_password_clients=nnoe\n");
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> config.initCustom(custom.toString()));
            Assertions.assertInstanceOf(ConfigException.class, error.getCause());
            Assertions.assertEquals("none", Config.mysql_caching_sha2_password_clients);
        } finally {
            Config.mysql_caching_sha2_password_clients = original;
        }
    }

    @Test
    public void testExternalScanSchedulerRejectsNonPositiveStartupValues() throws Exception {
        assertExternalScanSchedulerRejectsNonPositiveValues(false);
    }

    @Test
    public void testExternalScanSchedulerRejectsNonPositiveCustomStartupValues() throws Exception {
        assertExternalScanSchedulerRejectsNonPositiveValues(true);
    }

    private void assertExternalScanSchedulerRejectsNonPositiveValues(boolean custom) throws Exception {
        Config config = new Config();
        config.init(configFile("").toString());
        for (String name : EXTERNAL_SCAN_SCHEDULER_CONFIGS) {
            Field field = Config.class.getField(name);
            int original = field.getInt(null);
            try {
                for (String value : new String[] {"0", "-1"}) {
                    Path invalid = configFile(name + "=" + value + "\n");
                    IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class, () -> {
                        if (custom) {
                            config.initCustom(invalid.toString());
                        } else {
                            config.init(invalid.toString());
                        }
                    });
                    Assertions.assertTrue(error.getMessage().contains(name));
                    Assertions.assertInstanceOf(ConfigException.class, error.getCause());
                    Assertions.assertTrue(error.getCause().getMessage().contains("must be greater than 0"));
                    Assertions.assertEquals(original, field.getInt(null));
                }
            } finally {
                field.setInt(null, original);
            }
        }
    }

    @Test
    public void testExternalScanSchedulerAcceptsPositiveStartupValuesAndStaysImmutable() throws Exception {
        Config config = new Config();
        for (String name : EXTERNAL_SCAN_SCHEDULER_CONFIGS) {
            Field field = Config.class.getField(name);
            int original = field.getInt(null);
            try {
                config.init(configFile(name + "=1\n").toString());
                Assertions.assertEquals(1, field.getInt(null));
                config.initCustom(configFile(name + "= 128 \n").toString());
                Assertions.assertEquals(128, field.getInt(null));
                config.init(configFile(name + "=\n").toString());
                Assertions.assertEquals(128, field.getInt(null));
                Assertions.assertThrows(ConfigException.class, () -> ConfigBase.setMutableConfig(name, "8"));
                Assertions.assertEquals(128, field.getInt(null));
            } finally {
                field.setInt(null, original);
            }
        }
    }

    @Test
    public void testGrpcConnectTimeoutBoundsBeforePublication() throws Exception {
        // Netty reads a zero connect timeout as no timeout at all, and a negative one is invalid.
        String name = "grpc_connect_timeout_ms";
        Field field = Config.class.getField(name);
        int original = field.getInt(null);
        Config config = new Config();
        try {
            for (String invalid : new String[] {"0", "-1"}) {
                Assertions.assertThrows(IllegalArgumentException.class,
                        () -> config.init(configFile(name + "=" + invalid + "\n").toString()), invalid);
                Assertions.assertEquals(original, field.getInt(null), invalid);
                Assertions.assertThrows(ConfigException.class,
                        () -> ConfigBase.setMutableConfig(name, invalid), invalid);
                Assertions.assertEquals(original, field.getInt(null), invalid);
            }
            // The smallest valid value must work at startup and during a runtime update.
            config.init(configFile(name + "=1\n").toString());
            Assertions.assertEquals(1, field.getInt(null));
            field.setInt(null, original);
            ConfigBase.setMutableConfig(name, "1");
            Assertions.assertEquals(1, field.getInt(null));
        } finally {
            field.setInt(null, original);
        }
    }

    private static Path configFile(String contents) throws Exception {
        Path file = Files.createTempFile("fe_ut_options_", ".conf");
        file.toFile().deleteOnExit();
        Files.writeString(file, contents);
        return file;
    }

    @Test
    public void testSensitivePropertyRegexIsValidatedDuringStartupAndCustomLoading() throws Exception {
        String original = Config.datasource_sensitive_property_pattern;
        try {
            Config config = new Config();
            config.init(configFile("datasource_sensitive_property_pattern=custom[.]value\n").toString());
            Assertions.assertEquals("custom[.]value", Config.datasource_sensitive_property_pattern);
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> config.init(configFile("datasource_sensitive_property_pattern=[\n").toString()));
            Assertions.assertEquals("custom[.]value", Config.datasource_sensitive_property_pattern);
            Path custom = configFile("datasource_sensitive_property_pattern=(?!)\n");
            config.initCustom(custom.toString());
            Assertions.assertEquals("(?!)", Config.datasource_sensitive_property_pattern);
            Files.writeString(custom, "datasource_sensitive_property_pattern=[\n");
            Assertions.assertThrows(IllegalArgumentException.class, () -> config.initCustom(custom.toString()));
            Assertions.assertEquals("(?!)", Config.datasource_sensitive_property_pattern);
            config.init(configFile("datasource_sensitive_property_pattern=\n").toString());
            Assertions.assertEquals("", Config.datasource_sensitive_property_pattern);
        } finally {
            Config.datasource_sensitive_property_pattern = original;
        }
    }

    @Test
    public void testRegexValidationUsesTheValueAfterConfigTrimming() throws Exception {
        String original = Config.datasource_sensitive_property_pattern;
        try {
            Assertions.assertThrows(ConfigException.class,
                    () -> ConfigBase.setMutableConfig("datasource_sensitive_property_pattern", "\\ "));
            Assertions.assertEquals(original, Config.datasource_sensitive_property_pattern);
        } finally {
            Config.datasource_sensitive_property_pattern = original;
        }
    }

    @Test
    public void testSetEmptyArray() throws ConfigException {
        ConfigBase.setMutableConfig("mysql_compat_var_whitelist", "a,b,c");
        ConfigBase.setMutableConfig("mysql_compat_var_whitelist", "");
        Assert.assertEquals("array length should be 0", 0, Config.mysql_compat_var_whitelist.length);
    }

    @Test
    public void testMysqlRestrictedUrlParametersUseCustomStartupOverride() throws Exception {
        String[] original = Config.jdbc_mysql_restricted_url_parameters;
        String originalDriverPath = Config.jdbc_driver_secure_path;
        try {
            Assertions.assertArrayEquals(new String[] {
                    "allowLoadLocalInfile", "allowUrlInLocalInfile", "allowLoadLocalInfileInPath"}, original);
            Config config = new Config();
            config.init(configFile("jdbc_mysql_restricted_url_parameters= connectTimeout , socketTimeout \n")
                    .toString());
            Assertions.assertArrayEquals(new String[] {"connectTimeout", "socketTimeout"},
                    Config.jdbc_mysql_restricted_url_parameters);

            config.initCustom(configFile("jdbc_mysql_restricted_url_parameters= connectionTimeZone , useUnicode \n"
                    + "jdbc_driver_secure_path=${java.io.tmpdir}/custom-drivers\n").toString());
            Assertions.assertArrayEquals(new String[] {"connectionTimeZone", "useUnicode"},
                    Config.jdbc_mysql_restricted_url_parameters);
            Assertions.assertEquals(System.getProperty("java.io.tmpdir") + "/custom-drivers",
                    Config.jdbc_driver_secure_path);
        } finally {
            Config.jdbc_mysql_restricted_url_parameters = original;
            Config.jdbc_driver_secure_path = originalDriverPath;
        }
    }

    // File-path and JDBC security configs are set at startup. ADMIN SET FRONTEND CONFIG uses
    // setMutableConfig, which must reject runtime changes to them.
    @Test
    public void testSecurityPathConfigsAreNotRuntimeMutable() {
        String[] opsOnlyConfigs = {
                "jdbc_driver_url_white_list",
                "jdbc_drivers_dir",
                "jdbc_driver_secure_path",
                "jdbc_mysql_restricted_url_parameters",
                "tmp_dir",
                "plugin_dir",
                "s3_load_endpoint_white_list",
                "force_sqlserver_jdbc_encrypt_false",
        };
        for (String key : opsOnlyConfigs) {
            ConfigException e = Assert.assertThrows(key + " should not be runtime-mutable",
                    ConfigException.class, () -> ConfigBase.setMutableConfig(key, "x"));
            Assert.assertTrue(e.getMessage().contains("is not mutable"));
        }
    }

    @Test
    public void testRejectDeprecatedInvertedIndexV1WithWhitespace() throws Exception {
        String originFormat = Config.inverted_index_storage_format;
        try {
            ConfigBase.setMutableConfig("inverted_index_storage_format", "V2");
            ConfigException dynamicException = Assert.assertThrows(ConfigException.class,
                    () -> ConfigBase.setMutableConfig("inverted_index_storage_format", " V1 "));
            Assert.assertTrue(dynamicException.getMessage().contains("Inverted index V1 is deprecated"));
            Assert.assertEquals("V2", Config.inverted_index_storage_format);

            Config.inverted_index_storage_format = "V2";
            ConfigException startupException = Assert.assertThrows(ConfigException.class,
                    () -> InvertedIndexStorageFormatValidator.rejectStartupV1(" V1 "));
            Assert.assertTrue(startupException.getMessage().contains("inverted_index_storage_format=V1"));
            Assert.assertEquals("V2", Config.inverted_index_storage_format);
        } finally {
            Config.inverted_index_storage_format = originFormat;
        }
    }

    @Test
    public void testStatisticsScannerConcurrencyConfig() throws Exception {
        for (String key : List.of("statistics_sql_max_scanners_concurrency",
                "statistics_sql_max_file_scanners_concurrency")) {
            Field field = Config.getField(key);
            int previous = field.getInt(null);
            try {
                ConfigBase.setMutableConfig(key, "256");
                Assertions.assertEquals(256, field.getInt(null));
                for (String invalid : List.of("-1", "257", "unknown")) {
                    Assertions.assertThrows(ConfigException.class, () -> ConfigBase.setMutableConfig(key, invalid));
                    Assertions.assertEquals(256, field.getInt(null));
                }
                ConfigBase.setMutableConfig(key, "0");
                Assertions.assertEquals(0, field.getInt(null));

                new Config().init(configFile(key + "=257").toString());
                ConfigException exception = Assertions.assertThrows(ConfigException.class,
                        Config::validateStatisticsScannerConcurrency);
                Assertions.assertTrue(exception.getMessage().contains(key));
            } finally {
                field.setInt(null, previous);
            }
        }
    }

    @Test
    public void testCloudWarmUpSchedulerIntervalMustBePositive() throws ConfigException {
        int original = Config.cloud_warm_up_job_scheduler_interval_millisecond;
        try {
            ConfigBase.setMutableConfig("cloud_warm_up_job_scheduler_interval_millisecond", "2000");
            Assert.assertEquals(2000, Config.cloud_warm_up_job_scheduler_interval_millisecond);

            ConfigException zeroException = Assert.assertThrows(ConfigException.class,
                    () -> ConfigBase.setMutableConfig("cloud_warm_up_job_scheduler_interval_millisecond", "0"));
            Assert.assertTrue(zeroException.getMessage().contains("must be greater than 0"));
            Assert.assertEquals(2000, Config.cloud_warm_up_job_scheduler_interval_millisecond);

            ConfigException negativeException = Assert.assertThrows(ConfigException.class,
                    () -> ConfigBase.setMutableConfig("cloud_warm_up_job_scheduler_interval_millisecond", "-1"));
            Assert.assertTrue(negativeException.getMessage().contains("must be greater than 0"));
            Assert.assertEquals(2000, Config.cloud_warm_up_job_scheduler_interval_millisecond);
        } finally {
            Config.cloud_warm_up_job_scheduler_interval_millisecond = original;
        }
    }
}
