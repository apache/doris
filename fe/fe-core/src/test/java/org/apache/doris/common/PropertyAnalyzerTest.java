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

import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.DateLiteralUtils;
import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.resource.Tag;
import org.apache.doris.thrift.TCompressionType;
import org.apache.doris.thrift.TInvertedIndexFileStorageFormat;
import org.apache.doris.thrift.TStorageFormat;
import org.apache.doris.thrift.TStorageMedium;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;


public class PropertyAnalyzerTest {
    @Test
    public void testVariantTableValidation() throws AnalysisException {
        Column variant = Mockito.mock(Column.class);
        Mockito.when(variant.getType()).thenReturn(Type.VARIANT);
        Index badIndex = new Index(1, "idx", List.of("v"), IndexType.INVERTED,
                Map.of("field_pattern", "a.bad%2e"), "");
        PropertyAnalyzer.validateVariantTable(false, List.of(variant), List.of(badIndex));
        Mockito.when(variant.getVariantEnableNestedGroup()).thenReturn(true);
        PropertyAnalyzer.validateVariantTable(false, List.of(variant), List.of(badIndex));
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.validateVariantTable(true, List.of(variant), List.of()));
        Mockito.when(variant.getVariantEnableNestedGroup()).thenReturn(false);
        Mockito.when(variant.getChildren()).thenReturn(List.of(new Column("a.bad%2e", Type.INT)));
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.validateVariantTable(true, List.of(variant), List.of()));
        Mockito.when(variant.getChildren()).thenReturn(List.of(new Column("a.good%2E", Type.INT)));
        PropertyAnalyzer.validateVariantTable(true, List.of(variant), List.of());
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.validateVariantTable(true, List.of(variant), List.of(badIndex)));
        Index goodIndex = new Index(2, "good", List.of("v"), IndexType.INVERTED,
                Map.of("field_pattern", "a.good%2E*"), "");
        PropertyAnalyzer.validateVariantTable(true, List.of(variant), List.of(goodIndex));
    }

    @Test
    public void testRejectVariantEscapeAlterAndExternal() throws AnalysisException {
        PropertyAnalyzer.rejectVariantEscapeDotsInKeysAlter(null);
        PropertyAnalyzer.rejectVariantEscapeDotsInKeysAlter(Map.of("other", "true"));
        for (String key : List.of("variant_escape_dots_in_keys", "VARIANT_ESCAPE_DOTS_IN_KEYS")) {
            for (String value : List.of("true", "false", "invalid")) {
                Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                        () -> PropertyAnalyzer.rejectVariantEscapeDotsInKeysAlter(Map.of(key, value)));
                Assertions.assertThrows(AnalysisException.class,
                        () -> PropertyAnalyzer.rejectVariantEscapeDotsInKeysExternal(Map.of(key, value)));
            }
        }
    }

    @Test
    public void testConsistentVariantSources() throws AnalysisException {
        String key = PropertyAnalyzer.PROPERTIES_VARIANT_ESCAPE_DOTS_IN_KEYS;
        OlapTable escaped = Mockito.mock(OlapTable.class);
        Mockito.when(escaped.getVariantEscapeDotsInKeys()).thenReturn(true);
        Mockito.when(escaped.getBaseSchema()).thenReturn(List.of(new Column("v", Type.VARIANT)));
        OlapTable legacy = Mockito.mock(OlapTable.class);
        Mockito.when(legacy.getBaseSchema()).thenReturn(List.of(new Column("v", Type.VARIANT)));
        OlapTable integers = Mockito.mock(OlapTable.class);
        Mockito.when(integers.getBaseSchema()).thenReturn(List.of(new Column("k", Type.INT)));
        OlapTable escapedIntegers = Mockito.mock(OlapTable.class);
        Mockito.when(escapedIntegers.getVariantEscapeDotsInKeys()).thenReturn(true);
        Mockito.when(escapedIntegers.getBaseSchema()).thenReturn(List.of(new Column("k", Type.INT)));
        Assertions.assertEquals(Map.of(), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(), List.of(escapedIntegers), true));
        Assertions.assertEquals(Map.of(key, "true"), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(), List.of(escapedIntegers), false));
        Assertions.assertEquals(Map.of(key, "true"), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(), List.of(integers, escaped), true));
        Assertions.assertEquals(Map.of(), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(), List.of(legacy), true));
        Assertions.assertEquals(Map.of(key, "true"), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(key, "TRUE"), List.of(escaped), true));
        Assertions.assertEquals(Map.of(), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(key, "FALSE"), List.of(legacy), true));
        for (Map<String, String> props : List.of(Map.<String, String>of(), Map.of(key, "true"), Map.of(key, "false"))) {
            Assertions.assertThrows(AnalysisException.class, () -> PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                    props, List.of(legacy, escaped), true));
        }
        Assertions.assertThrows(AnalysisException.class, () -> PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(key, "false"), List.of(escaped), true));
        Assertions.assertThrows(AnalysisException.class, () -> PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(key, "true"), List.of(legacy), true));
        Assertions.assertEquals(Map.of(key, "true"), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(key, "true"), List.of(integers, Mockito.mock(TableIf.class)), true));
        Assertions.assertEquals(Map.of(key, "true"), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(), List.of(legacy, escaped), false));
    }

    @Test
    public void testInheritVariantEscapeDotsInKeys() throws AnalysisException {
        String key = PropertyAnalyzer.PROPERTIES_VARIANT_ESCAPE_DOTS_IN_KEYS;
        OlapTable escaped = Mockito.mock(OlapTable.class);
        Mockito.when(escaped.getVariantEscapeDotsInKeys()).thenReturn(true);
        OlapTable legacy = Mockito.mock(OlapTable.class);
        TableIf external = Mockito.mock(TableIf.class);
        Assertions.assertEquals(Map.of(key, "true"), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(key, "TRUE"), List.of(legacy, external), false));
        Assertions.assertEquals(Map.of(), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(key, "FALSE"), List.of(escaped), false));
        Assertions.assertEquals(Map.of(key, "true"), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(), List.of(escaped), false));
        Assertions.assertEquals(Map.of(), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(), List.of(legacy), false));
        Assertions.assertEquals(Map.of(), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(), List.of(external), false));
        Assertions.assertEquals(Map.of(), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(null, List.of(), false));
        Assertions.assertEquals(Map.of(key, "true"), PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(), List.of(legacy, external, escaped), false));
        Assertions.assertThrows(AnalysisException.class, () -> PropertyAnalyzer.inheritVariantEscapeDotsInKeys(
                Map.of(key, "invalid"), List.of(escaped), false));
    }

    @Test
    public void testBinlogTtlRejectsValuesBelowDisabledSentinel() throws AnalysisException {
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_TTL_SECONDS, "-1");
        Assertions.assertEquals("-1", PropertyAnalyzer.analyzeBinlogConfig(properties)
                .get(PropertyAnalyzer.PROPERTIES_BINLOG_TTL_SECONDS));

        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_TTL_SECONDS, "-2");
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.analyzeBinlogConfig(properties));
    }

    @Test
    public void testAnalyzeBinlogConfig() throws AnalysisException {
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "TRUE");
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_TTL_SECONDS, "60");
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_MAX_BYTES, "1024");
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_MAX_HISTORY_NUMS, "10");
        properties.put(PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE, "false");
        Map<String, String> analyzed = PropertyAnalyzer.analyzeBinlogConfig(properties);
        Assertions.assertEquals(Map.of(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "true",
                PropertyAnalyzer.PROPERTIES_BINLOG_TTL_SECONDS, "60",
                PropertyAnalyzer.PROPERTIES_BINLOG_MAX_BYTES, "1024",
                PropertyAnalyzer.PROPERTIES_BINLOG_MAX_HISTORY_NUMS, "10"), analyzed);
        Assertions.assertEquals(Map.of(PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE, "false"), properties);

        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "False");
        Assertions.assertEquals("false", PropertyAnalyzer.analyzeBinlogConfig(properties)
                .get(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE));

        for (Map.Entry<String, String> invalid : Map.of(
                PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "Invalid binlog enable value: yes",
                "binlog.ttl_second", "Unknown binlog property: binlog.ttl_second",
                "binlog.compaction", "Unknown binlog property: binlog.compaction").entrySet()) {
            Map<String, String> invalidProperties = new HashMap<>();
            invalidProperties.put(invalid.getKey(), "yes");
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> PropertyAnalyzer.analyzeBinlogConfig(invalidProperties));
            Assertions.assertTrue(exception.getMessage().contains(invalid.getValue()), exception.getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ROW", "row", "STATEMENT_AND_SNAPSHOT", "statement_and_snapshot", "rows"})
    public void testReplacedBinlogKeysAreRejected(String value) {
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "true");
        properties.put(PropertyAnalyzer.PROPERTIES_LEGACY_BINLOG_FORMAT, value);
        AnalysisException format = Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.analyzeBinlogConfig(properties));
        Assertions.assertTrue(format.getMessage().contains("Property binlog.format is no longer supported, use "
                + "\"changelog.enable\" = \"true\" to enable changelog, or remove it for CCR binlog"),
                format.getMessage());

        properties.remove(PropertyAnalyzer.PROPERTIES_LEGACY_BINLOG_FORMAT);
        properties.put(PropertyAnalyzer.PROPERTIES_LEGACY_BINLOG_NEED_HISTORICAL_VALUE, value);
        AnalysisException historical = Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.analyzeBinlogConfig(properties));
        Assertions.assertTrue(historical.getMessage().contains("Property binlog.need_historical_value is no longer "
                + "supported, use changelog.need_historical_value instead"), historical.getMessage());
    }

    @Test
    public void testAnalyzeChangelogConfig() throws AnalysisException {
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE, "TRUE");
        properties.put(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS, "-1");
        properties.put(PropertyAnalyzer.PROPERTIES_CHANGELOG_NEED_HISTORICAL_VALUE, "False");
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "true");
        Map<String, String> analyzed = PropertyAnalyzer.analyzeChangelogConfig(properties);
        Assertions.assertEquals("true", analyzed.get(PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE));
        // The retention is checked against changelog.enable once the effective configuration is known.
        Assertions.assertEquals("-1", analyzed.get(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS));
        Assertions.assertEquals("false", analyzed.get(PropertyAnalyzer.PROPERTIES_CHANGELOG_NEED_HISTORICAL_VALUE));
        Assertions.assertEquals(Map.of(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "true"), properties);

        for (Map.Entry<String, String> invalid : Map.of(
                PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE, "Invalid changelog.enable value: yes",
                PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS, "Invalid changelog.ttl_seconds value: yes",
                PropertyAnalyzer.PROPERTIES_CHANGELOG_NEED_HISTORICAL_VALUE,
                "Invalid changelog.need_historical_value value: yes",
                "changelog.format", "Unknown changelog property: changelog.format").entrySet()) {
            Map<String, String> invalidProperties = new HashMap<>();
            invalidProperties.put(invalid.getKey(), "yes");
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> PropertyAnalyzer.analyzeChangelogConfig(invalidProperties));
            Assertions.assertTrue(exception.getMessage().contains(invalid.getValue()), exception.getMessage());
        }
    }

    @Test
    public void testLegacyBinlogPropertiesOfPersistedMetadata() {
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "true");
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_TTL_SECONDS, "60");
        properties.put(PropertyAnalyzer.PROPERTIES_LEGACY_BINLOG_FORMAT, "Row");
        properties.put(PropertyAnalyzer.PROPERTIES_LEGACY_BINLOG_NEED_HISTORICAL_VALUE, "true");
        properties.put(PropertyAnalyzer.PROPERTIES_LEGACY_BINLOG_CONFIG_VERSION, "2");
        Assertions.assertTrue(PropertyAnalyzer.isLegacyChangelog(properties));
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "false");
        Assertions.assertFalse(PropertyAnalyzer.isLegacyChangelog(properties));
        properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "true");
        properties.put(PropertyAnalyzer.PROPERTIES_LEGACY_BINLOG_FORMAT, "STATEMENT_AND_SNAPSHOT");
        Assertions.assertFalse(PropertyAnalyzer.isLegacyChangelog(properties));

        PropertyAnalyzer.removeLegacyBinlogProperties(properties);
        Assertions.assertEquals(Map.of(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "true",
                PropertyAnalyzer.PROPERTIES_BINLOG_TTL_SECONDS, "60"), properties);
        Assertions.assertFalse(PropertyAnalyzer.isLegacyChangelog(properties));
    }

    @Test
    public void testRowTtlProperties() throws AnalysisException {
        Map<String, String> properties = new HashMap<>();
        Assertions.assertFalse(PropertyAnalyzer.analyzeEnableRowTtl(properties, KeysType.DUP_KEYS));
        Assertions.assertFalse(PropertyAnalyzer.analyzeEnableRowTtl(null, KeysType.DUP_KEYS));

        properties.put("function_column.enable_row_ttl", "true");
        properties.put("function_column.ttl_col", "event_time");
        properties.put("function_column.ttl", "2 hours");
        properties.put("function_column.ttl_time_zone", "UTC");

        Assertions.assertTrue(PropertyAnalyzer.analyzeEnableRowTtl(properties, KeysType.DUP_KEYS));
        Assertions.assertEquals(7_200_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros(properties.get("function_column.ttl")));
        Assertions.assertEquals("+00:00", PropertyAnalyzer.analyzeRowTtlTimeZone(properties));
        Assertions.assertEquals("+00:00", properties.get("function_column.ttl_time_zone"));
        properties.put("function_column.ttl_time_zone", "+08:30");
        Assertions.assertEquals("+08:30", PropertyAnalyzer.analyzeRowTtlTimeZone(properties));
        Assertions.assertEquals(30_600, PropertyAnalyzer.parseRowTtlTimeZoneOffsetSeconds("+08:30"));
        properties.put("function_column.ttl_time_zone", "Z");
        Assertions.assertEquals("+00:00", PropertyAnalyzer.analyzeRowTtlTimeZone(properties));
        for (String invalidTimeZone : List.of("Asia/Shanghai", "SYSTEM", "+08", "+0800", " +08:00",
                "+08:00:01", "-12:01", "+14:01")) {
            properties.put("function_column.ttl_time_zone", invalidTimeZone);
            Assertions.assertThrows(AnalysisException.class,
                    () -> PropertyAnalyzer.analyzeRowTtlTimeZone(properties));
        }
        properties.put("function_column.ttl_time_zone", "+00:00");
        Assertions.assertEquals(604_800_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("1 week"));
        Assertions.assertEquals(1_209_600_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("2 weeks"));
        Assertions.assertEquals(86_400_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("1 day"));
        Assertions.assertEquals(172_800_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("2 days"));
        Assertions.assertEquals(86_400_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("1d"));
        Assertions.assertEquals(3_600_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("1h"));
        Assertions.assertEquals(60_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("1 minute"));
        Assertions.assertEquals(120_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("2 minutes"));
        Assertions.assertEquals(60_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("1m"));
        Assertions.assertEquals(1_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("1 second"));
        Assertions.assertEquals(2_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("2 seconds"));
        Assertions.assertEquals(1_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("1s"));
        Assertions.assertEquals(5_000_000L,
                PropertyAnalyzer.parseRowTtlDurationMicros("5"));
        Assertions.assertEquals(0L, PropertyAnalyzer.parseRowTtlDurationMicros("0"));

        properties.remove("function_column.ttl");
        Assertions.assertEquals("function_column.ttl_col and function_column.ttl must be set together",
                Assertions.assertThrows(AnalysisException.class,
                        () -> PropertyAnalyzer.analyzeEnableRowTtl(properties, KeysType.DUP_KEYS))
                        .getDetailMessage());

        properties.remove("function_column.ttl_col");
        properties.put("function_column.ttl", "1 day");
        Assertions.assertEquals("function_column.ttl_col and function_column.ttl must be set together",
                Assertions.assertThrows(AnalysisException.class,
                        () -> PropertyAnalyzer.analyzeEnableRowTtl(properties, KeysType.DUP_KEYS))
                        .getDetailMessage());

        properties.put("function_column.ttl_col", "event_time");
        properties.put("function_column.ttl", "-1");
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.parseRowTtlDurationMicros(properties.get("function_column.ttl")));
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.analyzeEnableRowTtl(properties, KeysType.AGG_KEYS));
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.parseRowTtlDurationMicros(Long.MAX_VALUE + "week"));
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.parseRowTtlDurationMicros("abc"));
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.parseRowTtlDurationMicros("1 month"));

        Map<String, String> rowTtlWithSequenceProperties = new HashMap<>();
        rowTtlWithSequenceProperties.put("function_column.enable_row_ttl", "true");
        rowTtlWithSequenceProperties.put("function_column.ttl_col", "event_time");
        rowTtlWithSequenceProperties.put("function_column.ttl", "1 day");
        Map<String, String> sequenceProperties = Map.of(
                "function_column.sequence_col", "event_time",
                "function_column.sequence_type", "bigint",
                "sequence_mapping.sequence_time", "event_time");
        for (Map.Entry<String, String> sequenceProperty : sequenceProperties.entrySet()) {
            rowTtlWithSequenceProperties.put(sequenceProperty.getKey(), sequenceProperty.getValue());
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> PropertyAnalyzer.analyzeEnableRowTtl(
                            rowTtlWithSequenceProperties, KeysType.UNIQUE_KEYS));
            Assertions.assertEquals(PropertyAnalyzer.ROW_TTL_SEQUENCE_COLUMN_CONFLICT,
                    exception.getDetailMessage());
            rowTtlWithSequenceProperties.remove(sequenceProperty.getKey());
        }

        Map<String, String> disabledRowTtlWithSequence = new HashMap<>();
        disabledRowTtlWithSequence.put("function_column.enable_row_ttl", "false");
        disabledRowTtlWithSequence.put("function_column.sequence_type", "bigint");
        Assertions.assertFalse(PropertyAnalyzer.analyzeEnableRowTtl(
                disabledRowTtlWithSequence, KeysType.UNIQUE_KEYS));

        Map<String, String> directProperties = new HashMap<>();
        directProperties.put("function_column.enable_row_ttl", "true");
        Assertions.assertTrue(PropertyAnalyzer.analyzeEnableRowTtl(directProperties, KeysType.UNIQUE_KEYS));
        Assertions.assertTrue(PropertyAnalyzer.analyzeEnableRowTtl(directProperties, KeysType.DUP_KEYS));
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.analyzeEnableRowTtl(directProperties, KeysType.AGG_KEYS));
        directProperties.put("function_column.ttl_time_zone", "+00:00");
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.analyzeEnableRowTtl(directProperties, KeysType.DUP_KEYS));
        directProperties.remove("function_column.ttl_time_zone");

        Map<String, String> disabledProperties = new HashMap<>();
        disabledProperties.put("function_column.ttl_col", "event_time");
        disabledProperties.put("function_column.ttl", "1 day");
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.analyzeEnableRowTtl(disabledProperties, KeysType.DUP_KEYS));
        disabledProperties.put("function_column.enable_row_ttl", "false");
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.analyzeEnableRowTtl(disabledProperties, KeysType.DUP_KEYS));
        directProperties.put("function_column.enable_row_ttl", "invalid");
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.analyzeEnableRowTtl(directProperties, KeysType.DUP_KEYS));
    }

    @Test
    public void testBfColumns() throws AnalysisException {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("k1", PrimitiveType.INT));
        columns.add(new Column("k2", PrimitiveType.TINYINT));
        columns.add(new Column("v1",
                        ScalarType.createType(PrimitiveType.VARCHAR), false, AggregateType.REPLACE, "", ""));
        columns.add(new Column("v2",
                        ScalarType.createType(PrimitiveType.BIGINT), false, AggregateType.SUM, "0", ""));
        columns.get(0).setIsKey(true);
        columns.get(1).setIsKey(true);

        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "k1");

        Set<String> bfColumns = PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, KeysType.AGG_KEYS);
        Assertions.assertEquals(Sets.newHashSet("k1"), bfColumns);
    }

    @Test
    public void testBfColumnsError() {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("k1", PrimitiveType.INT));
        columns.add(new Column("k2", PrimitiveType.TINYINT));
        columns.add(new Column("k3", PrimitiveType.BOOLEAN));
        columns.add(new Column("v1",
                        ScalarType.createType(PrimitiveType.VARCHAR), false, AggregateType.REPLACE, "", ""));
        columns.add(new Column("v2", ScalarType.createType(PrimitiveType.BIGINT), false, AggregateType.SUM, "0", ""));
        columns.get(0).setIsKey(true);
        columns.get(1).setIsKey(true);

        Map<String, String> properties = Maps.newHashMap();

        // no bf columns
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "");
        try {
            Assertions.assertEquals(Sets.newHashSet(), PropertyAnalyzer.analyzeBloomFilterColumns(
                    properties, columns, KeysType.AGG_KEYS));
        } catch (AnalysisException e) {
            Assertions.fail();
        }

        // k4 not exist
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "k4");
        try {
            PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, KeysType.AGG_KEYS);
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("column does not exist in table"));
        }

        // tinyint not supported
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "k2");
        try {
            PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, KeysType.AGG_KEYS);
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("TINYINT is not supported"));
        }

        // bool not supported
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "k3");
        try {
            PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, KeysType.AGG_KEYS);
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("BOOLEAN is not supported"));
        }

        // not replace value
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "v2");
        try {
            PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, KeysType.AGG_KEYS);
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Bloom filter index should only be used"));
        }

        // reduplicated column
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "k1,K1");
        try {
            PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, KeysType.AGG_KEYS);
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Reduplicated bloom filter column"));
        }
    }

    @Test
    public void testBfFpp() throws AnalysisException {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_BF_FPP, "0.05");
        Assertions.assertEquals(0.05, PropertyAnalyzer.analyzeBloomFilterFpp(properties), 0.0001);
    }

    @Test
    public void testAnalyzeFileCacheTtlSeconds() throws AnalysisException {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_FILE_CACHE_TTL_SECONDS, "0");
        Assertions.assertEquals(0L, PropertyAnalyzer.analyzeTTL(properties));

        properties.put(PropertyAnalyzer.PROPERTIES_FILE_CACHE_TTL_SECONDS,
                String.valueOf(PropertyAnalyzer.MAX_FILE_CACHE_TTL_SECONDS));
        Assertions.assertEquals(PropertyAnalyzer.MAX_FILE_CACHE_TTL_SECONDS, PropertyAnalyzer.analyzeTTL(properties));

        properties.put(PropertyAnalyzer.PROPERTIES_FILE_CACHE_TTL_SECONDS,
                String.valueOf(PropertyAnalyzer.MAX_FILE_CACHE_TTL_SECONDS + 1L));
        try {
            PropertyAnalyzer.analyzeTTL(properties);
            Assertions.fail("Expected an AnalysisException to be thrown");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("please use "
                    + PropertyAnalyzer.MAX_FILE_CACHE_TTL_SECONDS));
        }

        properties.put(PropertyAnalyzer.PROPERTIES_FILE_CACHE_TTL_SECONDS, String.valueOf(Long.MAX_VALUE));
        try {
            PropertyAnalyzer.analyzeTTL(properties);
            Assertions.fail("Expected an AnalysisException to be thrown");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Larger values may overflow in BE"));
            Assertions.assertTrue(e.getMessage().contains("please use"));
        }

        properties.put(PropertyAnalyzer.PROPERTIES_FILE_CACHE_TTL_SECONDS, "invalid");
        try {
            PropertyAnalyzer.analyzeTTL(properties);
            Assertions.fail("Expected an AnalysisException to be thrown");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("formats error or is out of range"));
        }
    }

    @Test
    public void testStorageMedium() throws AnalysisException {
        long tomorrowTs = System.currentTimeMillis() / 1000 + 86400;
        String tomorrowTimeStr = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault())
                .format(Instant.ofEpochMilli(tomorrowTs * 1000));

        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME, tomorrowTimeStr);
        DataProperty dataProperty = PropertyAnalyzer.analyzeDataProperty(properties, new DataProperty(TStorageMedium.SSD));
        // avoid UT fail because time zone different
        DateLiteral dateLiteral = DateLiteralUtils.createDateLiteral(tomorrowTimeStr, Type.DATETIME);
        Assertions.assertEquals(dateLiteral.unixTimestamp(TimeUtils.getTimeZone()), dataProperty.getCooldownTimeMs());
    }

    @Test
    public void testStorageFormat() throws AnalysisException {
        HashMap<String, String> propertiesV1 = Maps.newHashMap();
        HashMap<String, String> propertiesV2 = Maps.newHashMap();
        HashMap<String, String> propertiesDefault = Maps.newHashMap();
        propertiesV1.put(PropertyAnalyzer.PROPERTIES_STORAGE_FORMAT, "v1");
        propertiesV2.put(PropertyAnalyzer.PROPERTIES_STORAGE_FORMAT, "v2");
        propertiesDefault.put(PropertyAnalyzer.PROPERTIES_STORAGE_FORMAT, "default");
        Assertions.assertEquals(TStorageFormat.V2, PropertyAnalyzer.analyzeStorageFormat(null));
        Assertions.assertEquals(TStorageFormat.V2, PropertyAnalyzer.analyzeStorageFormat(propertiesV2));
        Assertions.assertEquals(TStorageFormat.V2, PropertyAnalyzer.analyzeStorageFormat(propertiesDefault));
        AnalysisException e = Assertions.assertThrows(AnalysisException.class, () -> {
            PropertyAnalyzer.analyzeStorageFormat(propertiesV1);
        });
        Assertions.assertTrue(e.getMessage().contains("Storage format V1 has been deprecated since version 0.14," + " please use V2 instead"),
                "unexpected message: " + e.getMessage());
    }

    @Test
    public void testTag() throws AnalysisException {
        HashMap<String, String> properties = Maps.newHashMap();
        properties.put("tag.location", "l1");
        properties.put("other", "prop");
        Map<String, String> tagMap = PropertyAnalyzer.analyzeBackendTagsProperties(properties, null);
        Assertions.assertEquals("l1", tagMap.get("location"));
        Assertions.assertEquals(1, tagMap.size());
        Assertions.assertEquals(1, properties.size());

        properties.clear();
        tagMap = PropertyAnalyzer.analyzeBackendTagsProperties(properties, Tag.DEFAULT_BACKEND_TAG);
        Assertions.assertEquals(1, tagMap.size());
        Assertions.assertEquals(Tag.DEFAULT_BACKEND_TAG.value, tagMap.get(Tag.TYPE_LOCATION));
    }

    @Test
    public void testStorageDictPageSize() throws AnalysisException {
        Map<String, String> properties = Maps.newHashMap();

        // Test default value
        Assertions.assertEquals(PropertyAnalyzer.STORAGE_DICT_PAGE_SIZE_DEFAULT_VALUE,
                PropertyAnalyzer.analyzeStorageDictPageSize(properties));

        // Test valid value
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_DICT_PAGE_SIZE, "8192"); // 8KB
        Assertions.assertEquals(8192, PropertyAnalyzer.analyzeStorageDictPageSize(properties));

        // Test lower boundary value
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_DICT_PAGE_SIZE, "4096"); // 4KB
        Assertions.assertEquals(4096, PropertyAnalyzer.analyzeStorageDictPageSize(properties));

        // Test upper boundary value
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_DICT_PAGE_SIZE, "10485760"); // 10MB
        Assertions.assertEquals(10485760, PropertyAnalyzer.analyzeStorageDictPageSize(properties));

        // Test invalid number format
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_DICT_PAGE_SIZE, "invalid");
        try {
            PropertyAnalyzer.analyzeStorageDictPageSize(properties);
            Assertions.fail("Expected an AnalysisException to be thrown");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Invalid storage dict page size"));
        }

        // Test value below minimum limit
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_DICT_PAGE_SIZE, "-1024"); // 1KB
        try {
            PropertyAnalyzer.analyzeStorageDictPageSize(properties);
            Assertions.fail("Expected an AnalysisException to be thrown");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Storage dict page size must be between 0 and 100MB"));
        }

        // Test value above maximum limit
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_DICT_PAGE_SIZE, "209715200"); // 200MB
        try {
            PropertyAnalyzer.analyzeStorageDictPageSize(properties);
            Assertions.fail("Expected an AnalysisException to be thrown");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Storage dict page size must be between 0 and 100MB"));
        }
    }

    @Test
    public void testStoragePageSize() throws AnalysisException {
        Map<String, String> properties = Maps.newHashMap();

        // Test default value
        Assertions.assertEquals(PropertyAnalyzer.STORAGE_PAGE_SIZE_DEFAULT_VALUE,
                PropertyAnalyzer.analyzeStoragePageSize(properties));

        // Test valid value
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_PAGE_SIZE, "8192"); // 8KB
        Assertions.assertEquals(8192, PropertyAnalyzer.analyzeStoragePageSize(properties));

        // Test lower boundary value
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_PAGE_SIZE, "4096"); // 4KB
        Assertions.assertEquals(4096, PropertyAnalyzer.analyzeStoragePageSize(properties));

        // Test upper boundary value
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_PAGE_SIZE, "10485760"); // 10MB
        Assertions.assertEquals(10485760, PropertyAnalyzer.analyzeStoragePageSize(properties));

        // Test invalid number format
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_PAGE_SIZE, "invalid");
        try {
            PropertyAnalyzer.analyzeStoragePageSize(properties);
            Assertions.fail("Expected an AnalysisException to be thrown");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Invalid storage page size"));
        }

        // Test value below minimum limit
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_PAGE_SIZE, "1024"); // 1KB
        try {
            PropertyAnalyzer.analyzeStoragePageSize(properties);
            Assertions.fail("Expected an AnalysisException to be thrown");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Storage page size must be between 4KB and 10MB"));
        }

        // Test value above maximum limit
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_PAGE_SIZE, "20971520"); // 20MB
        try {
            PropertyAnalyzer.analyzeStoragePageSize(properties);
            Assertions.fail("Expected an AnalysisException to be thrown");
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Storage page size must be between 4KB and 10MB"));
        }
    }

    @Test
    public void testAnalyzeInvertedIndexFileStorageFormat() throws AnalysisException {
        String originFormat = Config.inverted_index_storage_format;
        try {
            Config.inverted_index_storage_format = "V3";
            TInvertedIndexFileStorageFormat result = PropertyAnalyzer.analyzeInvertedIndexFileStorageFormat(null);
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.V3, result);

            // Config=V1 with no explicit property: V1 config is ignored, falls through to V3
            Config.inverted_index_storage_format = "V1";
            result = PropertyAnalyzer.analyzeInvertedIndexFileStorageFormat(new HashMap<>());
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.V3, result);

            Map<String, String> propertiesWithV1 = new HashMap<>();
            propertiesWithV1.put(PropertyAnalyzer.PROPERTIES_INVERTED_INDEX_STORAGE_FORMAT, "v1");
            AnalysisException v1Ex = Assertions.assertThrows(AnalysisException.class,
                    () -> PropertyAnalyzer.analyzeInvertedIndexFileStorageFormat(propertiesWithV1));
            Assertions.assertTrue(v1Ex.getMessage().contains(
                    "Inverted index V1 is deprecated and no longer allowed for new index creation."));

            Map<String, String> propertiesWithV2 = new HashMap<>();
            propertiesWithV2.put(PropertyAnalyzer.PROPERTIES_INVERTED_INDEX_STORAGE_FORMAT, "v2");
            result = PropertyAnalyzer.analyzeInvertedIndexFileStorageFormat(propertiesWithV2);
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.V2, result);

            Map<String, String> propertiesWithV3 = new HashMap<>();
            propertiesWithV3.put(PropertyAnalyzer.PROPERTIES_INVERTED_INDEX_STORAGE_FORMAT, "v3");
            result = PropertyAnalyzer.analyzeInvertedIndexFileStorageFormat(propertiesWithV3);
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.V3, result);

            // "default" + Config=V1: falls through to V3 (current default when config is not V2)
            Config.inverted_index_storage_format = "V1";
            Map<String, String> propertiesWithDefaultV1 = new HashMap<>();
            propertiesWithDefaultV1.put(PropertyAnalyzer.PROPERTIES_INVERTED_INDEX_STORAGE_FORMAT, "default");
            result = PropertyAnalyzer.analyzeInvertedIndexFileStorageFormat(propertiesWithDefaultV1);
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.V3, result);

            Config.inverted_index_storage_format = "V2";
            Map<String, String> propertiesWithDefaultV2 = new HashMap<>();
            propertiesWithDefaultV2.put(PropertyAnalyzer.PROPERTIES_INVERTED_INDEX_STORAGE_FORMAT, "default");
            result = PropertyAnalyzer.analyzeInvertedIndexFileStorageFormat(propertiesWithDefaultV2);
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.V2, result);

            Map<String, String> propertiesWithUnknown = new HashMap<>();
            propertiesWithUnknown.put(PropertyAnalyzer.PROPERTIES_INVERTED_INDEX_STORAGE_FORMAT, "unknown_format");
            try {
                PropertyAnalyzer.analyzeInvertedIndexFileStorageFormat(propertiesWithUnknown);
                Assertions.fail("Expected AnalysisException was not thrown");
            } catch (AnalysisException e) {
                Assertions.assertEquals(
                        "errCode = 2, detailMessage = unknown inverted index storage format: unknown_format",
                        e.getMessage());
            }
        } finally {
            Config.inverted_index_storage_format = originFormat;
        }
    }

    @Test
    public void testAnalyzePartitionInvertedIndexFileStorageFormat() throws AnalysisException {
        String originFormat = Config.inverted_index_storage_format;
        String originDeployMode = Config.deploy_mode;
        String originCloudUniqueId = Config.cloud_unique_id;
        boolean originPartitionFormatRollout = Config.enable_partition_inverted_index_storage_format_rollout;
        try {
            Config.deploy_mode = "cloud";
            Config.cloud_unique_id = "";
            Config.enable_partition_inverted_index_storage_format_rollout = true;

            Map<String, String> properties = new HashMap<>();
            Config.inverted_index_storage_format = "SNII";
            properties.put(PropertyAnalyzer.PROPERTIES_PARTITION_INVERTED_INDEX_STORAGE_FORMAT, "V3");
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.V3,
                    PropertyAnalyzer.analyzePartitionInvertedIndexFileStorageFormat(properties));

            properties.put(PropertyAnalyzer.PROPERTIES_PARTITION_INVERTED_INDEX_STORAGE_FORMAT, "default");
            AnalysisException defaultException = Assertions.assertThrows(AnalysisException.class,
                    () -> PropertyAnalyzer.analyzePartitionInvertedIndexFileStorageFormat(properties));
            Assertions.assertTrue(defaultException.getMessage().contains("does not support 'default'"));

            properties.put(PropertyAnalyzer.PROPERTIES_PARTITION_INVERTED_INDEX_STORAGE_FORMAT, "V1");
            AnalysisException v1Exception = Assertions.assertThrows(AnalysisException.class,
                    () -> PropertyAnalyzer.analyzePartitionInvertedIndexFileStorageFormat(properties));
            Assertions.assertTrue(v1Exception.getMessage().contains("only supports V2, V3 and SNII"));

            properties.put(PropertyAnalyzer.PROPERTIES_PARTITION_INVERTED_INDEX_STORAGE_FORMAT, "SNII");
            Config.enable_partition_inverted_index_storage_format_rollout = false;
            Assertions.assertNull(PropertyAnalyzer.analyzePartitionInvertedIndexFileStorageFormat(properties));
            Assertions.assertFalse(properties.containsKey(
                    PropertyAnalyzer.PROPERTIES_PARTITION_INVERTED_INDEX_STORAGE_FORMAT));

            Config.enable_partition_inverted_index_storage_format_rollout = true;
            Config.deploy_mode = "local";
            properties.put(PropertyAnalyzer.PROPERTIES_PARTITION_INVERTED_INDEX_STORAGE_FORMAT, "SNII");
            AnalysisException localException = Assertions.assertThrows(AnalysisException.class,
                    () -> PropertyAnalyzer.analyzePartitionInvertedIndexFileStorageFormat(properties));
            Assertions.assertTrue(localException.getMessage().contains("only supported in cloud mode"));
        } finally {
            Config.inverted_index_storage_format = originFormat;
            Config.deploy_mode = originDeployMode;
            Config.cloud_unique_id = originCloudUniqueId;
            Config.enable_partition_inverted_index_storage_format_rollout = originPartitionFormatRollout;
        }
    }

    @Test
    public void testAnalyzeVariantMaxSparseColumnStatisticsSize() throws AnalysisException {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_VARIANT_MAX_SPARSE_COLUMN_STATISTICS_SIZE, "0");
        try {
            PropertyAnalyzer.analyzeVariantMaxSparseColumnStatisticsSize(properties, 0);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
        properties.clear();
        properties.put(PropertyAnalyzer.PROPERTIES_VARIANT_MAX_SPARSE_COLUMN_STATISTICS_SIZE, "1");
        Assertions.assertEquals(1, PropertyAnalyzer.analyzeVariantMaxSparseColumnStatisticsSize(properties, 0));
        Assertions.assertFalse(properties.containsKey(
                PropertyAnalyzer.PROPERTIES_VARIANT_MAX_SPARSE_COLUMN_STATISTICS_SIZE));
        properties.clear();
        properties.put(PropertyAnalyzer.PROPERTIES_VARIANT_MAX_SPARSE_COLUMN_STATISTICS_SIZE, "-1");
        try {
            PropertyAnalyzer.analyzeVariantMaxSparseColumnStatisticsSize(properties, 0);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
        properties.clear();
        properties.put(PropertyAnalyzer.PROPERTIES_VARIANT_MAX_SPARSE_COLUMN_STATISTICS_SIZE, "50001");
        try {
            PropertyAnalyzer.analyzeVariantMaxSparseColumnStatisticsSize(properties, 0);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
        properties.clear();
        properties.put(PropertyAnalyzer.PROPERTIES_VARIANT_MAX_SPARSE_COLUMN_STATISTICS_SIZE, "invalid");
        try {
            PropertyAnalyzer.analyzeVariantMaxSparseColumnStatisticsSize(properties, 0);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
    }

    @Test
    public void testCheckDefaultVariantMaxSparseColumnStatisticsSize() {
        // The debug_variant_* variables can only be set with debug points enabled.
        boolean originalEnableDebugPoints = Config.enable_debug_points;
        try {
            Config.enable_debug_points = true;
            SessionVariable sessionVariable = new SessionVariable();
            UnsupportedOperationException e = Assertions.assertThrows(UnsupportedOperationException.class,
                    () -> sessionVariable.checkDefaultVariantMaxSparseColumnStatisticsSize("0"));
            Assertions.assertTrue(e.getMessage().contains("it must between 1 and 50000"), e.getMessage());
            sessionVariable.checkDefaultVariantMaxSparseColumnStatisticsSize("1");
        } finally {
            Config.enable_debug_points = originalEnableDebugPoints;
        }
    }

    @Test
    public void testAnalyzeSequenceMap() throws AnalysisException {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("k1", PrimitiveType.INT));
        columns.add(new Column("k2", PrimitiveType.TINYINT));
        columns.add(new Column("s1", PrimitiveType.DATETIMEV2));
        columns.add(new Column("s2", PrimitiveType.BIGINT));
        columns.add(new Column("c",
                ScalarType.createType(PrimitiveType.VARCHAR), false, AggregateType.REPLACE, "", ""));
        columns.add(
                new Column("d", ScalarType.createType(PrimitiveType.BIGINT), false, AggregateType.REPLACE, "0", ""));
        columns.add(new Column("e", ScalarType.createType(PrimitiveType.FLOAT), false, AggregateType.REPLACE, "0", ""));
        columns.get(0).setIsKey(true);
        columns.get(1).setIsKey(true);

        Map<String, String> properties = Maps.newHashMap();

        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s1", "c,d");
        // test not unique table
        try {
            PropertyAnalyzer.analyzeSeqMapping(properties, columns, KeysType.AGG_KEYS);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
        // test conflict with PROPERTIES_FUNCTION_COLUMN
        properties.put(PropertyAnalyzer.PROPERTIES_FUNCTION_COLUMN + "." + PropertyAnalyzer.PROPERTIES_SEQUENCE_TYPE,
                "");
        try {
            PropertyAnalyzer.analyzeSeqMapping(properties, columns, KeysType.UNIQUE_KEYS);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
        // test sequence column data type doesn't correct
        properties.clear();
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".c", "s1, d");
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s2", "e");
        try {
            PropertyAnalyzer.analyzeSeqMapping(properties, columns, KeysType.UNIQUE_KEYS);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
        // test sequence column not exists
        properties.clear();
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s3", "s1,c,d");
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s2", "e");
        try {
            PropertyAnalyzer.analyzeSeqMapping(properties, columns, KeysType.UNIQUE_KEYS);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
        // test mapping column not exits
        properties.clear();
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s1", "c,d");
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s2", "e,f");
        try {
            PropertyAnalyzer.analyzeSeqMapping(properties, columns, KeysType.UNIQUE_KEYS);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
        // test mapping column should not be key column
        properties.clear();
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s1", "c,d");
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s2", "e,k1");
        try {
            PropertyAnalyzer.analyzeSeqMapping(properties, columns, KeysType.UNIQUE_KEYS);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
        // test mapping column should cover all value column
        properties.clear();
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s1", "c");
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s2", "e");
        try {
            PropertyAnalyzer.analyzeSeqMapping(properties, columns, KeysType.UNIQUE_KEYS);
            Assertions.fail("Expected AnalysisException was not thrown");
        } catch (AnalysisException e) {
            Assertions.assertNotNull(e.getMessage());
        }
        // test ok
        properties.clear();
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s1", "c,d");
        properties.put(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".s2", "e");
        try {
            PropertyAnalyzer.analyzeSeqMapping(properties, columns, KeysType.UNIQUE_KEYS);
        } catch (AnalysisException e) {
            Assertions.fail();
        }
    }

    @Test
    public void testStorageCooldownTimeWithTzOffset() throws AnalysisException {
        // A known UTC instant: 2027-06-15 12:30:00 UTC
        ZonedDateTime zdt = ZonedDateTime.of(2027, 6, 15, 12, 30, 0, 0, ZoneOffset.UTC);
        long expectedMillis = zdt.toInstant().toEpochMilli();

        // +00:00 suffix — must be parsed as an instant via TZ_FORMATTER
        String cooldownStr = "2027-06-15 12:30:00+00:00";
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME, cooldownStr);
        DataProperty dp = PropertyAnalyzer.analyzeDataProperty(properties,
                new DataProperty(TStorageMedium.SSD));
        Assertions.assertEquals(expectedMillis, dp.getCooldownTimeMs(), "TZ offset +00:00 should parse as exact UTC instant");

        // -05:00 offset — same instant, different representation
        String cooldownStr2 = "2027-06-15 07:30:00-05:00";
        Map<String, String> properties2 = Maps.newHashMap();
        properties2.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        properties2.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME, cooldownStr2);
        DataProperty dp2 = PropertyAnalyzer.analyzeDataProperty(properties2,
                new DataProperty(TStorageMedium.SSD));
        Assertions.assertEquals(expectedMillis, dp2.getCooldownTimeMs(), "TZ offset -05:00 should parse as same UTC instant");
    }

    @Test
    public void testStorageCooldownTimeWithTzOffsetFractionalSeconds() throws AnalysisException {
        // A known UTC instant with fractional seconds: 2027-06-15 12:30:00.123456 UTC
        ZonedDateTime zdt = ZonedDateTime.of(2027, 6, 15, 12, 30, 0, 123456000, ZoneOffset.UTC);
        long expectedMillis = zdt.toInstant().toEpochMilli();

        // TIMESTAMPTZ(6) style string with +00:00 suffix
        String cooldownStr = "2027-06-15 12:30:00.123456+00:00";
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME, cooldownStr);
        DataProperty dp = PropertyAnalyzer.analyzeDataProperty(properties,
                new DataProperty(TStorageMedium.SSD));
        Assertions.assertEquals(expectedMillis, dp.getCooldownTimeMs(), "Fractional seconds with TZ offset should parse correctly");

        // TIMESTAMPTZ(0) — no fractional seconds, with +00:00
        String cooldownStr2 = "2027-06-15 12:30:00+00:00";
        Map<String, String> properties2 = Maps.newHashMap();
        properties2.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        properties2.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME, cooldownStr2);
        DataProperty dp2 = PropertyAnalyzer.analyzeDataProperty(properties2,
                new DataProperty(TStorageMedium.SSD));
        Assertions.assertEquals(ZonedDateTime.of(2027, 6, 15, 12, 30, 0, 0, ZoneOffset.UTC)
                        .toInstant().toEpochMilli(), dp2.getCooldownTimeMs(), "No fractional seconds (precision 0) should still parse");
    }

    @Test
    public void testStorageCooldownTimeInvalidTzFormat() throws AnalysisException {
        // A value that looks like it has a TZ offset but is malformed
        // (missing minutes in offset) — should fall back to MAX_COOLDOWN_TIME_MS
        // instead of throwing an exception.
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME, "2027-06-15 12:30:00+00");
        DataProperty dp = PropertyAnalyzer.analyzeDataProperty(properties,
                new DataProperty(TStorageMedium.SSD));
        Assertions.assertEquals(DataProperty.MAX_COOLDOWN_TIME_MS, dp.getCooldownTimeMs(), "Malformed TZ offset should fall back to MAX");
    }

    @Test
    public void testStorageCooldownTimeStrictDateValidation() throws AnalysisException {
        // An invalid calendar date with a valid TZ offset (Feb 29 in a
        // non-leap year) must be rejected by the STRICT resolver rather
        // than silently normalized to Feb 28, and should fall back to
        // MAX_COOLDOWN_TIME_MS.
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME,
                "2027-02-29 00:00:00+00:00");
        DataProperty dp = PropertyAnalyzer.analyzeDataProperty(properties,
                new DataProperty(TStorageMedium.SSD));
        Assertions.assertEquals(DataProperty.MAX_COOLDOWN_TIME_MS, dp.getCooldownTimeMs(), "Invalid date (Feb 29 in non-leap year) should fall back to MAX");

        // Also test an impossible month (month=13)
        Map<String, String> properties2 = Maps.newHashMap();
        properties2.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        properties2.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME,
                "2027-13-01 00:00:00+00:00");
        DataProperty dp2 = PropertyAnalyzer.analyzeDataProperty(properties2,
                new DataProperty(TStorageMedium.SSD));
        Assertions.assertEquals(DataProperty.MAX_COOLDOWN_TIME_MS, dp2.getCooldownTimeMs(), "Invalid month (13) should fall back to MAX");
    }

    @Test
    public void testStorageCooldownTimeDstFallbackDistinctInstants() throws AnalysisException {
        // Two different UTC instants that would map to the same wall-clock
        // hour during America/Chicago DST fall-back (e.g. on 2026-11-01,
        // 01:30 CDT = 06:30 UTC and 01:30 CST = 07:30 UTC) must produce
        // different cooldown timestamps when expressed with explicit +00:00.
        //
        // Use dynamically-derived dates 5 years ahead so the test never
        // ages past System.currentTimeMillis() and gets rejected by the
        // future-time policy in analyzeDataProperty().
        ZonedDateTime baseUtc = ZonedDateTime.now(ZoneOffset.UTC).plusYears(5)
                .withHour(6).withMinute(30).withSecond(0).withNano(0);
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");

        // Earlier instant (e.g. 06:30 UTC)
        String earlierStr = fmt.format(baseUtc) + "+00:00";
        Map<String, String> propsEarlier = Maps.newHashMap();
        propsEarlier.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        propsEarlier.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME, earlierStr);
        DataProperty dpEarlier = PropertyAnalyzer.analyzeDataProperty(propsEarlier,
                new DataProperty(TStorageMedium.SSD));
        long earlierMillis = baseUtc.toInstant().toEpochMilli();
        Assertions.assertEquals(earlierMillis, dpEarlier.getCooldownTimeMs(), "Explicit +00:00 should parse earlier DST hour correctly");

        // Later instant (1 hour later, e.g. 07:30 UTC)
        ZonedDateTime laterUtc = baseUtc.plusHours(1);
        String laterStr = fmt.format(laterUtc) + "+00:00";
        Map<String, String> propsLater = Maps.newHashMap();
        propsLater.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        propsLater.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME, laterStr);
        DataProperty dpLater = PropertyAnalyzer.analyzeDataProperty(propsLater,
                new DataProperty(TStorageMedium.SSD));
        long laterMillis = laterUtc.toInstant().toEpochMilli();
        Assertions.assertEquals(laterMillis, dpLater.getCooldownTimeMs(), "Explicit +00:00 should parse later DST hour correctly");

        // The two instants must be distinct (1 hour apart).
        Assertions.assertEquals(3600000L, laterMillis - earlierMillis, "DST fall-back hours must differ by exactly 1 hour");
    }

    @Test
    public void testStorageCooldownTimeTzZoneIdsWinterTarget() throws AnalysisException {
        // Regression: when the session/JVM timezone is in DST (e.g.
        // America/Chicago in July = UTC-5), a cooldown value with Z/UTC/GMT
        // suffix pointing to a winter month (e.g. 2027-01 = CST, UTC-6) went
        // through the legacy DATETIME path because TZ_OFFSET_PATTERN only
        // matched numeric ±HH:MM offsets.  DateLiteralUtils.createDateLiteral()
        // first shifted the UTC instant using the current DST offset (-05:00),
        // then unixTimestamp() applied the target date's winter offset (-06:00),
        // producing a double-shifted wrong result.
        //
        // The fix normalizes Z/UTC/GMT to +00:00 and routes through
        // TZ_FORMATTER (instant-aware parse), bypassing the legacy path
        // entirely.
        TimeZone originalTimezone = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Chicago"));

            // Winter-target instant: 2027-01-01 00:00:00 UTC.
            ZonedDateTime winterZdt = ZonedDateTime.of(
                    2027, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);
            long expectedMillis = winterZdt.toInstant().toEpochMilli();

            // Test with Z suffix
            Map<String, String> propsZ = Maps.newHashMap();
            propsZ.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
            propsZ.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME,
                    "2027-01-01 00:00:00Z");
            DataProperty dpZ = PropertyAnalyzer.analyzeDataProperty(propsZ,
                    new DataProperty(TStorageMedium.SSD));
            Assertions.assertEquals(expectedMillis, dpZ.getCooldownTimeMs(), "'Z' suffix winter target must parse as UTC instant");

            // Test with UTC suffix
            Map<String, String> propsUtc = Maps.newHashMap();
            propsUtc.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
            propsUtc.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME,
                    "2027-01-01 00:00:00UTC");
            DataProperty dpUtc = PropertyAnalyzer.analyzeDataProperty(propsUtc,
                    new DataProperty(TStorageMedium.SSD));
            Assertions.assertEquals(expectedMillis, dpUtc.getCooldownTimeMs(), "'UTC' suffix winter target must parse as UTC instant");

            // Test with GMT suffix
            Map<String, String> propsGmt = Maps.newHashMap();
            propsGmt.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
            propsGmt.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME,
                    "2027-01-01 00:00:00GMT");
            DataProperty dpGmt = PropertyAnalyzer.analyzeDataProperty(propsGmt,
                    new DataProperty(TStorageMedium.SSD));
            Assertions.assertEquals(expectedMillis, dpGmt.getCooldownTimeMs(), "'GMT' suffix winter target must parse as UTC instant");

            // Summer-target Z with summer-time JVM must also work (baseline).
            ZonedDateTime summerZdt = ZonedDateTime.of(
                    2027, 7, 1, 0, 0, 0, 0, ZoneOffset.UTC);
            long expectedSummer = summerZdt.toInstant().toEpochMilli();
            Map<String, String> propsSummer = Maps.newHashMap();
            propsSummer.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
            propsSummer.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME,
                    "2027-07-01 00:00:00Z");
            DataProperty dpSummer = PropertyAnalyzer.analyzeDataProperty(propsSummer,
                    new DataProperty(TStorageMedium.SSD));
            Assertions.assertEquals(expectedSummer, dpSummer.getCooldownTimeMs(), "Summer target with JVM summer must also work");
        } finally {
            TimeZone.setDefault(originalTimezone);
        }
    }

    @Test
    public void testEscapedVariantPropertyAndStoragePathCodec() throws Exception {
        Map<String, String> properties = new HashMap<>();
        Assertions.assertFalse(PropertyAnalyzer.analyzeVariantEscapeDotsInKeys(properties));
        for (String value : new String[] {"true", "TRUE", "false", "FALSE"}) {
            properties.put(PropertyAnalyzer.PROPERTIES_VARIANT_ESCAPE_DOTS_IN_KEYS, value);
            Assertions.assertEquals(Boolean.parseBoolean(value),
                    PropertyAnalyzer.analyzeVariantEscapeDotsInKeys(properties));
            Assertions.assertTrue(properties.isEmpty());
        }
        properties.put(PropertyAnalyzer.PROPERTIES_VARIANT_ESCAPE_DOTS_IN_KEYS, "invalid");
        Assertions.assertThrows(AnalysisException.class,
                () -> PropertyAnalyzer.analyzeVariantEscapeDotsInKeys(properties));
        for (String key : new String[] {"", "a.b", "50%", "a%2Eb", "%25", "ordinary"}) {
            String encoded = PropertyAnalyzer.encodeVariantPathComponent(key);
            Assertions.assertEquals(key, PropertyAnalyzer.decodeVariantPathComponent(encoded));
            PropertyAnalyzer.validateVariantStoragePath("parent." + encoded);
        }
        for (String invalid : new String[] {"%", "%2", "%2e", "%20", "a%25%"}) {
            Assertions.assertThrows(AnalysisException.class,
                    () -> PropertyAnalyzer.validateVariantStoragePath("parent." + invalid));
        }
    }

    @Test
    public void testCompressionTypeCaseAndDefaultResolution() throws Exception {
        String original = Config.default_compression_type;
        try {
            Config.default_compression_type = "default_compression";
            Assertions.assertEquals(TCompressionType.LZ4F,
                    PropertyAnalyzer.getDefaultCompressionType());
            Assertions.assertEquals(TCompressionType.LZ4F,
                    PropertyAnalyzer.stringToCompressionType("DEFAULT_COMPRESSION"));

            Config.default_compression_type = "none";
            Assertions.assertEquals(TCompressionType.NO_COMPRESSION,
                    PropertyAnalyzer.getDefaultCompressionType());
            Assertions.assertEquals(TCompressionType.NO_COMPRESSION,
                    PropertyAnalyzer.stringToCompressionType("default_compression"));

            Config.default_compression_type = "zstd";
            Assertions.assertEquals(TCompressionType.ZSTD,
                    PropertyAnalyzer.getDefaultCompressionType());
            Assertions.assertEquals(TCompressionType.ZSTD,
                    PropertyAnalyzer.stringToCompressionType("DEFAULT_COMPRESSION"));
        } finally {
            Config.default_compression_type = original;
        }
    }
}
