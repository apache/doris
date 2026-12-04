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

import org.apache.doris.job.common.DataSourceType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class StreamingJdbcUrlNormalizerTest {

    @Test
    public void testNormalizeMysqlJdbcUrl() {
        String jdbcUrl = StreamingJdbcUrlNormalizer.normalize(
                DataSourceType.MYSQL, "jdbc:mysql://127.0.0.1:3306/test");

        Assertions.assertEquals("jdbc:mysql://127.0.0.1:3306/test?yearIsDateType=false"
                        + "&tinyInt1isBit=false&useUnicode=true&characterEncoding=utf-8",
                jdbcUrl);
        Assertions.assertFalse(jdbcUrl.contains("rewriteBatchedStatements"));
    }

    @Test
    public void testNormalizeMysqlJdbcUrlPreservesExplicitValues() {
        String jdbcUrl = "jdbc:mysql://127.0.0.1:3306/test?tinyInt1isBit=true"
                + "&yearIsDateType=true&useUnicode=false&characterEncoding=GBK";

        Assertions.assertEquals(jdbcUrl,
                StreamingJdbcUrlNormalizer.normalize(DataSourceType.MYSQL, jdbcUrl));

        String partialJdbcUrl = "jdbc:mysql://127.0.0.1:3306/test?yearIsDateType=true";
        Assertions.assertEquals(partialJdbcUrl + "&tinyInt1isBit=false"
                        + "&useUnicode=true&characterEncoding=utf-8",
                StreamingJdbcUrlNormalizer.normalize(DataSourceType.MYSQL, partialJdbcUrl));
    }

    @Test
    public void testNormalizeMysqlJdbcUrlMatchesExactParameterNames() {
        String jdbcUrl = "jdbc:mysql://127.0.0.1:3306/test?YEARISDATETYPE=true"
                + "&custom=characterEncoding=utf-8";

        Assertions.assertEquals(jdbcUrl + "&yearIsDateType=false&tinyInt1isBit=false"
                        + "&useUnicode=true&characterEncoding=utf-8",
                StreamingJdbcUrlNormalizer.normalize(DataSourceType.MYSQL, jdbcUrl));
    }

    @Test
    public void testNormalizeMysqlJdbcUrlIsIdempotent() {
        String jdbcUrl = "jdbc:mysql://127.0.0.1:3306/test?yearIsDateType=false"
                + "&tinyInt1isBit=false&useUnicode=true&characterEncoding=utf-8";

        Assertions.assertEquals(jdbcUrl,
                StreamingJdbcUrlNormalizer.normalize(DataSourceType.MYSQL, jdbcUrl));
    }

    @Test
    public void testNormalizeOceanBaseJdbcUrlUsesMysqlRules() {
        String jdbcUrl = StreamingJdbcUrlNormalizer.normalize(
                DataSourceType.OCEANBASE, "jdbc:mysql://127.0.0.1:2883/test");

        Assertions.assertEquals("jdbc:mysql://127.0.0.1:2883/test?yearIsDateType=false"
                        + "&tinyInt1isBit=false&useUnicode=true&characterEncoding=utf-8",
                jdbcUrl);
    }

    @Test
    public void testNormalizePostgresJdbcUrlDoesNotChange() {
        String jdbcUrl = "jdbc:postgresql://127.0.0.1:5432/test";

        Assertions.assertEquals(jdbcUrl,
                StreamingJdbcUrlNormalizer.normalize(DataSourceType.POSTGRES, jdbcUrl));
    }

    @Test
    public void testRejectsProhibitedMysqlPropertiesByPresence() {
        String[] names = {"allowLoadLocalInfile", "allowLoadLocalInfileInPath", "allowUrlInLocalInfile",
                "autoDeserialize", "queryInterceptors", "exceptionInterceptors",
                "connectionLifecycleInterceptors", "propertiesTransform", "socketFactory"};
        for (String name : names) {
            for (String value : new String[] {"", "=", "=false", "=true", "=secret"}) {
                for (DataSourceType source : new DataSourceType[] {DataSourceType.MYSQL, DataSourceType.OCEANBASE}) {
                    String url = "jdbc:mysql://host/db?" + name.toUpperCase(java.util.Locale.ROOT) + value;
                    IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                            () -> StreamingJdbcUrlNormalizer.validate(source, url));
                    Assertions.assertFalse(error.getMessage().contains("secret"));
                    Assertions.assertFalse(error.getMessage().contains("jdbc:"));
                }
            }
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> StreamingJdbcUrlNormalizer.validate(
                DataSourceType.MYSQL, "jdbc:mysql://host/db?%61utoDeserialize=false&autoDeserialize=true"));
        String pg = "jdbc:postgresql://host/db?socketFactory=allowed";
        Assertions.assertDoesNotThrow(() -> StreamingJdbcUrlNormalizer.validate(DataSourceType.POSTGRES, pg));
        Assertions.assertDoesNotThrow(() -> StreamingJdbcUrlNormalizer.validate(DataSourceType.MYSQL,
                "jdbc:mysql://host/db?custom=autoDeserialize&customSocketFactory=false"));
        Assertions.assertDoesNotThrow(() -> StreamingJdbcUrlNormalizer.validate(DataSourceType.MYSQL,
                "jdbc:mysql://host/db?note=(socketFactory=demo)"));
    }

    @Test
    public void testExistingMysqlUrlKeepsLegacyPropertiesDuringNormalization() {
        String url = "jdbc:mysql://host/db?allowLoadLocalInfile=false";
        String normalized = StreamingJdbcUrlNormalizer.normalize(DataSourceType.MYSQL, url);
        Assertions.assertTrue(normalized.startsWith(url + "&"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> StreamingJdbcUrlNormalizer.validate(DataSourceType.MYSQL, normalized));
    }

    @Test
    public void testEncodedDefaultPropertyNamesFollowConnectorDriverDecoding() {
        String url = "jdbc:mysql://host/db?%79earIsDateType=true&%74inyInt1isBit=true";
        Assertions.assertEquals(url + "&useUnicode=true&characterEncoding=utf-8",
                StreamingJdbcUrlNormalizer.normalize(DataSourceType.MYSQL, url));
        String host = "jdbc:mysql://address=(host=localhost)(yearIsDateType=true)/db";
        Assertions.assertEquals(host + "?yearIsDateType=false&tinyInt1isBit=false"
                        + "&useUnicode=true&characterEncoding=utf-8",
                StreamingJdbcUrlNormalizer.normalize(DataSourceType.MYSQL, host));
    }

}
