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

package org.apache.doris.load.routineload.kafka;

import org.apache.doris.common.util.DatasourcePrintableMap;

import com.google.common.base.Splitter;
import org.apache.commons.collections4.MapUtils;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

public enum KafkaConfiguration {

    KAFKA_BROKER_LIST("kafka_broker_list", null, value -> value.replace(" ", "")),

    KAFKA_TOPIC("kafka_topic", null, value -> value.replace(" ", "")),

    KAFKA_PARTITIONS("kafka_partitions", null, partitionsString ->
            Arrays.stream(partitionsString.replace(" ", "").split(","))
                    .map(Integer::parseInt)
                    .collect(Collectors.toList())),

    KAFKA_OFFSETS("kafka_offsets", null, offsetsString -> Splitter.on(",").trimResults().splitToList(offsetsString)),

    KAFKA_DEFAULT_OFFSETS("kafka_default_offsets", "OFFSET_END", offset -> offset),
    KAFKA_ORIGIN_DEFAULT_OFFSETS("kafka_origin_default_offsets", null, offset -> offset),
    KAFKA_TABLE_NAME_LOCATION("kafka_table_name_location", "key",
            value -> value.replace(" ", "")),
    KAFKA_TABLE_NAME_FORMAT("kafka_table_name_format", "TEXT",
            value -> value.replace(" ", "")),
    KAFKA_TEXT_TABLE_NAME_FIELD_INDEX("kafka_text_table_name_field_index", 0, Integer::parseInt),

    KAFKA_TEXT_TABLE_NAME_FIELD_DELIMITER("kafka_text_table_name_field_delimiter", ",",
            value -> value.replace(" ", ""));

    // Common Kafka property names used for security and authentication
    // These are passed through property.* prefix and validated for correctness
    public static final String SECURITY_PROTOCOL = "security.protocol";
    public static final String SASL_MECHANISM = "sasl.mechanism";
    public static final String SASL_JAAS_CONFIG = "sasl.jaas.config";

    // AWS MSK IAM authentication properties
    public static final String AWS_REGION = "aws.region";
    public static final String AWS_ACCESS_KEY = "aws.access_key";
    public static final String AWS_SECRET_KEY = "aws.secret_key";
    public static final String AWS_MSK_IAM_ROLE_ARN = "aws.role_arn";
    public static final String AWS_EXTERNAL_ID = "aws.external_id";
    public static final String AWS_PROFILE_NAME = "aws.profile_name";
    public static final String AWS_CREDENTIALS_PROVIDER = "aws.credentials_provider";

    public static final String SENSITIVE_PROPERTY_MASK = "******";

    public static Map<String, String> maskProperties(Map<String, String> properties) {
        return maskProperties(properties, "");
    }

    public static Map<String, String> maskProperties(Map<String, String> properties, String keyPrefix) {
        Map<String, String> maskedProperties = new HashMap<>();
        MapUtils.emptyIfNull(properties).forEach((key, value) -> maskedProperties.put(
                keyPrefix + key, isSensitiveProperty(key) ? SENSITIVE_PROPERTY_MASK : value));
        return maskedProperties;
    }

    public static boolean isSensitiveProperty(String key) {
        // librdkafka passes property names to its C API, which stops at the first NUL.
        int nulIndex = key.indexOf('\0');
        String effectiveKey = nulIndex >= 0 ? key.substring(0, nulIndex) : key;
        String lowerKey = effectiveKey.toLowerCase(Locale.ROOT);
        if (lowerKey.startsWith("property.")) {
            lowerKey = lowerKey.substring("property.".length());
            effectiveKey = effectiveKey.substring("property.".length());
        }
        return SASL_JAAS_CONFIG.equals(lowerKey)
                || AWS_ACCESS_KEY.equals(lowerKey)
                || "sasl.oauthbearer.config".equals(lowerKey)
                || DatasourcePrintableMap.isSensitiveKey(effectiveKey)
                || lowerKey.endsWith(".password")
                || lowerKey.endsWith(".secret")
                || lowerKey.endsWith(".secret_key")
                || lowerKey.endsWith(".secret.key")
                || lowerKey.endsWith(".session_key")
                || lowerKey.endsWith(".session.token")
                || lowerKey.contains(".private.key.")
                || lowerKey.endsWith(".private.key")
                || lowerKey.endsWith(".private_key")
                || lowerKey.endsWith(".passphrase")
                || "ssl.keystore.key".equals(lowerKey)
                || "ssl.key.pem".equals(lowerKey);
    }

    private final String name;

    public String getName() {
        return name;
    }

    private final Object defaultValue;

    private final Function<String, Object> converter;

    <T> KafkaConfiguration(String name, T defaultValue, Function<String, T> converter) {
        this.name = name;
        this.defaultValue = defaultValue;
        this.converter = (Function<String, Object>) converter;
    }

    KafkaConfiguration getByName(String name) {
        return Arrays.stream(KafkaConfiguration.values())
                .filter(config -> config.getName().equals(name))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown configuration " + name));
    }


    public <T> T getParameterValue(String param) {
        Object value = param != null ? converter.apply(param) : defaultValue;
        return (T) value;
    }
}
