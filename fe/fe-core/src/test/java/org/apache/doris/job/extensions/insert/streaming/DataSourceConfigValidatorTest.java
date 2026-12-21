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

package org.apache.doris.job.extensions.insert.streaming;

import org.apache.doris.datasource.jdbc.client.JdbcClient;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.util.StreamingJobUtils;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class DataSourceConfigValidatorTest {

    private static final int PG_MAX_IDENTIFIER_LENGTH = 63;

    @Test
    public void testSchemaChangeBehaviorAcceptsLegalValuesIgnoringCase() {
        for (DataSourceType source : new DataSourceType[] {DataSourceType.MYSQL, DataSourceType.POSTGRES}) {
            for (String value : new String[] {"evolve", "ignore", "EvOlVe", "IgNoRe"}) {
                DataSourceConfigValidator.validateSource(
                        Collections.singletonMap(DataSourceConfigKeys.SCHEMA_CHANGE_BEHAVIOR, value), source.name());
            }
        }
    }

    @Test
    public void testSchemaChangeBehaviorRejectsInvalidAndEmptyValues() {
        for (DataSourceType source : new DataSourceType[] {DataSourceType.MYSQL, DataSourceType.POSTGRES}) {
            for (String value : new String[] {"invalid", "", " "}) {
                IllegalArgumentException exception = Assert.assertThrows(IllegalArgumentException.class,
                        () -> DataSourceConfigValidator.validateSource(
                                Collections.singletonMap(DataSourceConfigKeys.SCHEMA_CHANGE_BEHAVIOR, value),
                                source.name()));
                Assert.assertTrue(exception.getMessage().contains(DataSourceConfigKeys.SCHEMA_CHANGE_BEHAVIOR));
            }
        }
    }

    @Test
    public void testUnsafeJdbcUrlProperties() {
        String[] names = {"allowLoadLocalInfile", "allowLoadLocalInfileInPath", "allowUrlInLocalInfile",
                "autoDeserialize", "queryInterceptors", "exceptionInterceptors", "connectionLifecycleInterceptors",
                "propertiesTransform", "socketFactory", "allowLocalInfile", "initSql", "InItSqL", "init%53ql"};
        for (String name : names) {
            String url = "jdbc:mysql://localhost/test?useSSL=false&" + name + "=value";
            IllegalArgumentException error = Assert.assertThrows(IllegalArgumentException.class,
                    () -> DataSourceConfigValidator.validateSource(
                            Collections.singletonMap(DataSourceConfigKeys.JDBC_URL, url), DataSourceType.MYSQL.name()));
            Assert.assertTrue(error.getMessage().contains("not allowed"));
        }
    }

    @Test
    public void testJdbcUrlValidationScope() {
        DataSourceConfigValidator.validateSource(Collections.singletonMap(DataSourceConfigKeys.JDBC_URL,
                "jdbc:postgresql://localhost/test?socketFactory=custom"), DataSourceType.POSTGRES.name());
        DataSourceConfigValidator.validateSource(Collections.singletonMap(DataSourceConfigKeys.JDBC_URL,
                "jdbc:mysql://localhost/test?useSSL=true&label=initSql"), DataSourceType.MYSQL.name());
        Assert.assertThrows(IllegalArgumentException.class, () -> DataSourceConfigValidator.validateSource(
                Collections.singletonMap(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost/test?bad%=value"),
                DataSourceType.OCEANBASE.name()));
    }

    private static Map<String, String> sslModeInput(String value) {
        Map<String, String> input = new HashMap<>();
        input.put(DataSourceConfigKeys.SSL_MODE, value);
        return input;
    }

    @Test
    public void testSslModeLegalValues() {
        DataSourceConfigValidator.validateSource(
                sslModeInput(DataSourceConfigKeys.SSL_MODE_DISABLE), DataSourceType.MYSQL.name());
        DataSourceConfigValidator.validateSource(
                sslModeInput(DataSourceConfigKeys.SSL_MODE_REQUIRE), DataSourceType.MYSQL.name());
        // verify-ca additionally requires ssl_rootcert; covered by testVerifyCaWithRootcertPasses.
    }

    @Test
    public void testSslModeRejectsMysqlUnderscoreSpelling() {
        assertReject(sslModeInput("verify_ca"));
    }

    @Test
    public void testSslModeRejectsVerifyFull() {
        assertReject(sslModeInput("verify-full"));
    }

    @Test
    public void testSslModeRejectsPreferredAndAllow() {
        assertReject(sslModeInput("preferred"));
        assertReject(sslModeInput("prefer"));
        assertReject(sslModeInput("allow"));
    }

    @Test
    public void testSslModeRejectsUppercaseVariants() {
        assertReject(sslModeInput("DISABLE"));
        assertReject(sslModeInput("Verify-CA"));
    }

    @Test
    public void testSslModeRejectsEmpty() {
        assertReject(sslModeInput(""));
    }

    @Test
    public void testSslModeOptional() {
        // ssl_mode is not required; validateSource should pass when absent
        Map<String, String> input = new HashMap<>();
        input.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://host/db");
        DataSourceConfigValidator.validateSource(input, DataSourceType.MYSQL.name());
    }

    @Test
    public void testVerifyCaRequiresRootcert() {
        Map<String, String> input = sslModeInput(DataSourceConfigKeys.SSL_MODE_VERIFY_CA);
        assertReject(input);
    }

    @Test
    public void testVerifyCaWithRootcertPasses() {
        Map<String, String> input = sslModeInput(DataSourceConfigKeys.SSL_MODE_VERIFY_CA);
        input.put(DataSourceConfigKeys.SSL_ROOTCERT, "FILE:ca.pem");
        DataSourceConfigValidator.validateSource(input, DataSourceType.MYSQL.name());
    }

    @Test
    public void testDisableWithoutRootcertPasses() {
        DataSourceConfigValidator.validateSource(
                sslModeInput(DataSourceConfigKeys.SSL_MODE_DISABLE), DataSourceType.MYSQL.name());
        DataSourceConfigValidator.validateSource(
                sslModeInput(DataSourceConfigKeys.SSL_MODE_REQUIRE), DataSourceType.MYSQL.name());
    }

    private static void assertReject(Map<String, String> input) {
        try {
            DataSourceConfigValidator.validateSource(input, DataSourceType.MYSQL.name());
            Assert.fail("expected IllegalArgumentException for input: " + input);
        } catch (IllegalArgumentException ignored) {
            // expected
        }
    }

    @Test
    public void testSlotNameAndPublicationNameAllowed() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://localhost:5432/db");
        props.put(DataSourceConfigKeys.SLOT_NAME, "my_custom_slot");
        props.put(DataSourceConfigKeys.PUBLICATION_NAME, "my_custom_pub");
        // Should not throw
        DataSourceConfigValidator.validateSource(props, DataSourceType.POSTGRES.name());
    }

    @Test
    public void testSlotNameAndPublicationNameNotRequired() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://localhost:5432/db");
        // Should not throw without slot_name and publication_name
        DataSourceConfigValidator.validateSource(props, DataSourceType.POSTGRES.name());
    }

    @Test
    public void testDefaultSlotNameFormat() {
        String slotName = DataSourceConfigKeys.defaultSlotName("12345");
        Assert.assertEquals("doris_cdc_12345", slotName);
        Assert.assertTrue(slotName.length() <= PG_MAX_IDENTIFIER_LENGTH);
    }

    @Test
    public void testDefaultPublicationNameFormat() {
        String pubName = DataSourceConfigKeys.defaultPublicationName("12345");
        Assert.assertEquals("doris_pub_12345", pubName);
        Assert.assertTrue(pubName.length() <= PG_MAX_IDENTIFIER_LENGTH);
    }

    @Test
    public void testDefaultNamesWithLargeJobId() {
        String maxJobId = String.valueOf(Long.MAX_VALUE);
        String slotName = DataSourceConfigKeys.defaultSlotName(maxJobId);
        String pubName = DataSourceConfigKeys.defaultPublicationName(maxJobId);
        Assert.assertTrue("Slot name should not exceed PG limit, actual: " + slotName.length(),
                slotName.length() <= PG_MAX_IDENTIFIER_LENGTH);
        Assert.assertTrue("Publication name should not exceed PG limit, actual: " + pubName.length(),
                pubName.length() <= PG_MAX_IDENTIFIER_LENGTH);
    }

    @Test
    public void testSlotNameRejectsInvalidPgIdentifiers() {
        String[] invalids = {
                "MyPub",              // uppercase
                "pub-name",           // hyphen
                "pub name",           // whitespace
                "pub'name",           // single quote
                "pub\"name",          // double quote
                "pub;drop",           // semicolon (SQL injection attempt)
                "1pub",               // starts with digit
                "",                   // empty
                "pub.name"            // dot
        };
        for (String invalid : invalids) {
            Map<String, String> props = new HashMap<>();
            props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://localhost:5432/db");
            props.put(DataSourceConfigKeys.SLOT_NAME, invalid);
            try {
                DataSourceConfigValidator.validateSource(props, DataSourceType.POSTGRES.name());
                Assert.fail("Expected IllegalArgumentException for slot_name='" + invalid + "'");
            } catch (IllegalArgumentException expected) {
                // ok
            }
        }
    }

    @Test
    public void testPublicationNameRejectsInvalidPgIdentifiers() {
        String[] invalids = {"MyPub", "pub-name", "pub'x", "pub\"x", "1pub", "pub name"};
        for (String invalid : invalids) {
            Map<String, String> props = new HashMap<>();
            props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://localhost:5432/db");
            props.put(DataSourceConfigKeys.PUBLICATION_NAME, invalid);
            try {
                DataSourceConfigValidator.validateSource(props, DataSourceType.POSTGRES.name());
                Assert.fail("Expected IllegalArgumentException for publication_name='" + invalid + "'");
            } catch (IllegalArgumentException expected) {
                // ok
            }
        }
    }

    @Test
    public void testSlotNameRejectsOverlongIdentifier() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i <= PG_MAX_IDENTIFIER_LENGTH; i++) {
            sb.append('a');
        }
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://localhost:5432/db");
        props.put(DataSourceConfigKeys.SLOT_NAME, sb.toString());
        try {
            DataSourceConfigValidator.validateSource(props, DataSourceType.POSTGRES.name());
            Assert.fail("Expected IllegalArgumentException for slot_name exceeding "
                    + PG_MAX_IDENTIFIER_LENGTH + " chars");
        } catch (IllegalArgumentException expected) {
            // ok
        }
    }

    @Test
    public void testSlotNameAcceptsValidPgIdentifiers() {
        String[] valids = {"my_slot", "_slot", "slot1", "a", "slot_with_digits_123"};
        for (String valid : valids) {
            Map<String, String> props = new HashMap<>();
            props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://localhost:5432/db");
            props.put(DataSourceConfigKeys.SLOT_NAME, valid);
            DataSourceConfigValidator.validateSource(props, DataSourceType.POSTGRES.name());
        }
    }

    @Test
    public void testSnapshotSplitSizeAcceptsPositiveInteger() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://host/db");
        props.put(DataSourceConfigKeys.SNAPSHOT_SPLIT_SIZE, "8192");
        DataSourceConfigValidator.validateSource(props, DataSourceType.MYSQL.name());
    }

    @Test
    public void testSnapshotSplitSizeRejectsNonNumeric() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://host/db");
        props.put(DataSourceConfigKeys.SNAPSHOT_SPLIT_SIZE, "abc");
        assertReject(props);
    }

    @Test
    public void testSnapshotSplitSizeRejectsZeroAndNegative() {
        for (String v : new String[]{"0", "-1"}) {
            Map<String, String> props = new HashMap<>();
            props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://host/db");
            props.put(DataSourceConfigKeys.SNAPSHOT_SPLIT_SIZE, v);
            assertReject(props);
        }
    }

    @Test
    public void testSnapshotParallelismAcceptsPositiveInteger() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://host/db");
        props.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "4");
        DataSourceConfigValidator.validateSource(props, DataSourceType.MYSQL.name());
    }

    @Test
    public void testSnapshotParallelismRejectsNonNumeric() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://host/db");
        props.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "abc");
        assertReject(props);
    }

    @Test
    public void testSnapshotParallelismRejectsZeroAndNegative() {
        for (String v : new String[]{"0", "-2"}) {
            Map<String, String> props = new HashMap<>();
            props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://host/db");
            props.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, v);
            assertReject(props);
        }
    }

    // ─── server_id ────────────────────────────────────────────────────────────

    private static Map<String, String> serverIdInput(String value) {
        Map<String, String> input = new HashMap<>();
        input.put(DataSourceConfigKeys.SERVER_ID, value);
        return input;
    }

    @Test
    public void testServerIdAcceptsSingleValue() {
        DataSourceConfigValidator.validateSource(serverIdInput("5400"), DataSourceType.MYSQL.name());
    }

    @Test
    public void testServerIdAcceptsRange() {
        DataSourceConfigValidator.validateSource(
                serverIdInput("5400-5408"), DataSourceType.MYSQL.name());
    }

    @Test
    public void testServerIdAcceptsRangeWithSpaces() {
        DataSourceConfigValidator.validateSource(
                serverIdInput("  5400 - 5408 "), DataSourceType.MYSQL.name());
    }

    @Test
    public void testServerIdRejectsMalformed() {
        // Each entry trips a different code path in parseServerIdRange.
        String[] invalids = {
                "abc",       // not numeric
                "5400-",     // missing end
                "-5408",     // missing start
                "5400--",    // empty after second dash split
                "5400-abc",  // non-numeric end
                " ",         // blank
                ""           // empty
        };
        for (String invalid : invalids) {
            try {
                DataSourceConfigValidator.validateSource(
                        serverIdInput(invalid), DataSourceType.MYSQL.name());
                Assert.fail("Expected IllegalArgumentException for server_id='" + invalid + "'");
            } catch (IllegalArgumentException expected) {
                Assert.assertTrue(
                        "Error message should reference server_id, got: " + expected.getMessage(),
                        expected.getMessage().contains("server_id"));
            }
        }
    }

    @Test
    public void testServerIdRejectsZero() {
        try {
            DataSourceConfigValidator.validateSource(serverIdInput("0"), DataSourceType.MYSQL.name());
            Assert.fail("Expected IllegalArgumentException for server_id='0'");
        } catch (IllegalArgumentException expected) {
            Assert.assertTrue(expected.getMessage().contains("server_id"));
        }
    }

    @Test
    public void testServerIdRejectsBackwardRange() {
        try {
            DataSourceConfigValidator.validateSource(
                    serverIdInput("5408-5400"), DataSourceType.MYSQL.name());
            Assert.fail("Expected IllegalArgumentException for server_id='5408-5400'");
        } catch (IllegalArgumentException expected) {
            Assert.assertTrue(expected.getMessage().contains("server_id"));
        }
    }

    @Test
    public void testServerIdRejectsNegative() {
        try {
            DataSourceConfigValidator.validateSource(serverIdInput("-5"), DataSourceType.MYSQL.name());
            Assert.fail("Expected IllegalArgumentException for server_id='-5'");
        } catch (IllegalArgumentException expected) {
            Assert.assertTrue(expected.getMessage().contains("server_id"));
        }
    }

    @Test
    public void testServerIdCrossFieldWidthRejected() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.SERVER_ID, "5400-5402");
        props.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "8");
        try {
            DataSourceConfigValidator.validateSource(props, DataSourceType.MYSQL.name());
            Assert.fail("Expected IllegalArgumentException for range size 3 < parallelism 8");
        } catch (IllegalArgumentException expected) {
            String msg = expected.getMessage();
            Assert.assertTrue("Message should reference snapshot_parallelism: " + msg,
                    msg.contains("snapshot_parallelism"));
            Assert.assertTrue("Message should reference server_id: " + msg,
                    msg.contains("server_id"));
        }
    }

    @Test
    public void testServerIdCrossFieldWidthSinglePassesWhenParallelismOne() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.SERVER_ID, "5400");
        props.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "1");
        DataSourceConfigValidator.validateSource(props, DataSourceType.MYSQL.name());
    }

    @Test
    public void testServerIdCrossFieldUsesDefaultParallelism() {
        // No snapshot_parallelism set -> default ("1"). Single-value server_id passes.
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.SERVER_ID, "5400");
        DataSourceConfigValidator.validateSource(props, DataSourceType.MYSQL.name());
    }

    @Test
    public void testServerIdOptional() {
        // server_id is optional; absence must not trip cross-field check.
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "4");
        DataSourceConfigValidator.validateSource(props, DataSourceType.MYSQL.name());
    }

    @Test
    public void testOceanBaseAcceptsMysqlJdbcUrl() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost:2883/test_db");

        DataSourceConfigValidator.validateSource(props, DataSourceType.OCEANBASE.name());
    }

    @Test
    public void testOceanBaseAllowsPartialPropertiesWithoutJdbcUrl() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "2");

        DataSourceConfigValidator.validateSource(props, DataSourceType.OCEANBASE.name());
    }

    @Test
    public void testOceanBaseServerIdRangeKeepsOriginalValidation() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.SERVER_ID, "5400");
        DataSourceConfigValidator.validateSource(props, DataSourceType.OCEANBASE.name());

        props.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "2");
        Assert.assertThrows(IllegalArgumentException.class,
                () -> DataSourceConfigValidator.validateSource(props, DataSourceType.OCEANBASE.name()));

        props.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "1");
        DataSourceConfigValidator.validateSource(props, DataSourceType.OCEANBASE.name());
    }

    @Test
    public void testOceanBaseRejectsNonMysqlJdbcUrl() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.JDBC_URL, "jdbc:oceanbase://localhost:2883/test_db");

        IllegalArgumentException exception = Assert.assertThrows(IllegalArgumentException.class,
                () -> DataSourceConfigValidator.validateSource(
                        props, DataSourceType.OCEANBASE.name()));

        Assert.assertTrue(exception.getMessage().contains("jdbc:mysql://"));
    }

    @Test
    public void testOceanBaseRejectsPostgresProperties() {
        for (String key : new String[] {
                DataSourceConfigKeys.SCHEMA,
                DataSourceConfigKeys.SLOT_NAME,
                DataSourceConfigKeys.PUBLICATION_NAME}) {
            Map<String, String> props = new HashMap<>();
            props.put(key, "value");

            IllegalArgumentException exception = Assert.assertThrows(
                    IllegalArgumentException.class,
                    () -> DataSourceConfigValidator.validateSource(
                            props, DataSourceType.OCEANBASE.name()));
            Assert.assertTrue(exception.getMessage().contains(key));
        }
    }

    @Test
    public void testOceanBaseDoesNotExposeSchemaChangeEnabled() {
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.SCHEMA_CHANGE_ENABLED, "false");

        IllegalArgumentException exception = Assert.assertThrows(IllegalArgumentException.class,
                () -> DataSourceConfigValidator.validateSource(
                        props, DataSourceType.OCEANBASE.name()));

        Assert.assertTrue(exception.getMessage().contains(DataSourceConfigKeys.SCHEMA_CHANGE_ENABLED));
    }

    @Test
    public void testOceanBaseSupportsEarliestOffset() {
        Assert.assertTrue(DataSourceConfigValidator.isValidOffset(
                DataSourceConfigKeys.OFFSET_EARLIEST, DataSourceType.OCEANBASE.name()));
        Assert.assertFalse(DataSourceConfigValidator.isValidOffset(
                DataSourceConfigKeys.OFFSET_EARLIEST, DataSourceType.POSTGRES.name()));
    }

    @Test
    public void testCompatibilityModePreflightIsNoopForExistingSources() throws Exception {
        DataSourceConfigValidator.validateSourceBeforeTableCreation(
                DataSourceType.MYSQL, new HashMap<>());
        DataSourceConfigValidator.validateSourceBeforeTableCreation(
                DataSourceType.POSTGRES, new HashMap<>());
    }

    @Test
    public void testOceanBaseMysqlCompatibilityModePasses() throws Exception {
        JdbcClient jdbcClient = mockOceanBaseCompatibilityMode(true, "MYSQL");

        try (MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class)) {
            utils.when(() -> StreamingJobUtils.getJdbcClient(
                            Mockito.eq(DataSourceType.OCEANBASE), Mockito.anyMap()))
                    .thenReturn(jdbcClient);

            DataSourceConfigValidator.validateSourceBeforeTableCreation(
                    DataSourceType.OCEANBASE, new HashMap<>());
        }

        Mockito.verify(jdbcClient).closeClient();
    }

    @Test
    public void testOceanBaseOracleCompatibilityModeIsRejected() throws Exception {
        JdbcClient jdbcClient = mockOceanBaseCompatibilityMode(true, "ORACLE");

        try (MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class)) {
            utils.when(() -> StreamingJobUtils.getJdbcClient(
                            Mockito.eq(DataSourceType.OCEANBASE), Mockito.anyMap()))
                    .thenReturn(jdbcClient);

            JobException exception = Assert.assertThrows(JobException.class,
                    () -> DataSourceConfigValidator.validateSourceBeforeTableCreation(
                            DataSourceType.OCEANBASE, new HashMap<>()));
            Assert.assertTrue(exception.getMessage().contains("Oracle compatibility mode"));
        }

        Mockito.verify(jdbcClient).closeClient();
    }

    @Test
    public void testOceanBaseUnknownCompatibilityModeIsRejected() throws Exception {
        JdbcClient jdbcClient = mockOceanBaseCompatibilityMode(true, "UNKNOWN");

        try (MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class)) {
            utils.when(() -> StreamingJobUtils.getJdbcClient(
                            Mockito.eq(DataSourceType.OCEANBASE), Mockito.anyMap()))
                    .thenReturn(jdbcClient);

            JobException exception = Assert.assertThrows(JobException.class,
                    () -> DataSourceConfigValidator.validateSourceBeforeTableCreation(
                            DataSourceType.OCEANBASE, new HashMap<>()));
            Assert.assertTrue(exception.getMessage().contains("UNKNOWN"));
        }

        Mockito.verify(jdbcClient).closeClient();
    }

    @Test
    public void testOceanBaseEmptyCompatibilityModeResultIsRejected() throws Exception {
        JdbcClient jdbcClient = mockOceanBaseCompatibilityMode(false, null);

        try (MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class)) {
            utils.when(() -> StreamingJobUtils.getJdbcClient(
                            Mockito.eq(DataSourceType.OCEANBASE), Mockito.anyMap()))
                    .thenReturn(jdbcClient);

            JobException exception = Assert.assertThrows(JobException.class,
                    () -> DataSourceConfigValidator.validateSourceBeforeTableCreation(
                            DataSourceType.OCEANBASE, new HashMap<>()));
            Assert.assertTrue(exception.getMessage().contains("Failed to determine"));
        }

        Mockito.verify(jdbcClient).closeClient();
    }

    @Test
    public void testOceanBaseCompatibilityModeQueryFailurePreservesCause() throws Exception {
        JdbcClient jdbcClient = Mockito.mock(JdbcClient.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(jdbcClient.getConnection()).thenReturn(connection);
        Mockito.when(connection.createStatement()).thenThrow(new IllegalStateException("query failed"));

        try (MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class)) {
            utils.when(() -> StreamingJobUtils.getJdbcClient(
                            Mockito.eq(DataSourceType.OCEANBASE), Mockito.anyMap()))
                    .thenReturn(jdbcClient);

            JobException exception = Assert.assertThrows(JobException.class,
                    () -> DataSourceConfigValidator.validateSourceBeforeTableCreation(
                            DataSourceType.OCEANBASE, new HashMap<>()));
            Assert.assertTrue(exception.getMessage().contains("query failed"));
            Assert.assertNotNull(exception.getCause());
        }

        Mockito.verify(jdbcClient).closeClient();
    }

    private JdbcClient mockOceanBaseCompatibilityMode(boolean hasResult, String mode)
            throws Exception {
        JdbcClient jdbcClient = Mockito.mock(JdbcClient.class);
        Connection connection = Mockito.mock(Connection.class);
        Statement statement = Mockito.mock(Statement.class);
        ResultSet resultSet = Mockito.mock(ResultSet.class);
        Mockito.when(jdbcClient.getConnection()).thenReturn(connection);
        Mockito.when(connection.createStatement()).thenReturn(statement);
        Mockito.when(statement.executeQuery("SHOW VARIABLES LIKE 'ob_compatibility_mode'"))
                .thenReturn(resultSet);
        Mockito.when(resultSet.next()).thenReturn(hasResult);
        Mockito.when(resultSet.getString(2)).thenReturn(mode);
        return jdbcClient;
    }
}
