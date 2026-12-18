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

package org.apache.doris.connector.hms;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.DorisConnectorException;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.stream.Stream;

/** Decodes the traditional view text stored in Hive Metastore. */
public final class HmsViewText {
    private static final Logger LOG = LogManager.getLogger(HmsViewText.class);
    private static final String PRESTO_VIEW_EXPANDED_SENTINEL = "/* Presto View */";
    private static final String PRESTO_VIEW_PREFIX = "/* Presto View: ";
    private static final String PRESTO_VIEW_SUFFIX = " */";
    private static final String PRESTO_VIEW_ORIGINAL_SQL_KEY = "originalSql";

    private HmsViewText() {
    }

    /**
     * Resolves a hive view's SQL body, a byte-faithful port of legacy {@code HMSExternalTable.getViewText}:
     * prefer {@code viewExpandedText} unless it is empty or the bare {@code "/* Presto View *}{@code /"}
     * sentinel, otherwise parse the base64 Presto/Trino definition out of {@code viewOriginalText}.
     */
    public static String resolveViewText(HmsTableInfo tableInfo) {
        String expanded = tableInfo.getViewExpandedText();
        if (expanded != null && !expanded.isEmpty() && !PRESTO_VIEW_EXPANDED_SENTINEL.equals(expanded)) {
            return expanded;
        }
        return parseTrinoViewDefinition(tableInfo.getViewOriginalText());
    }

    /**
     * The definition of a traditional Hive view: its {@link #resolveViewText resolved SQL} under {@code dialect}, with
     * the data columns followed by the partition keys. A missing or blank definition fails here.
     */
    public static ConnectorViewDefinition toViewDefinition(HmsTableInfo tableInfo, String dialect,
            List<ConnectorColumn> columns) {
        String sql = resolveViewText(tableInfo);
        if (sql == null || sql.isBlank()) {
            throw new DorisConnectorException("Hive view " + tableInfo.getDbName() + "." + tableInfo.getTableName()
                    + " has no view definition text");
        }
        // Hive stores the trailing PARTITIONED ON columns separately from the data columns.
        return new ConnectorViewDefinition(sql, dialect,
                Stream.concat(columns.stream(), tableInfo.getPartitionKeys().stream()).toList());
    }

    /**
     * Extracts the SQL out of a Presto/Trino view definition stored in {@code originalText}, a port of legacy
     * {@code HMSExternalTable.parseTrinoViewDefinition}. The format is
     * {@code "/* Presto View: <base64-json> *}{@code /"} where the JSON carries an {@code originalSql} field.
     * Returns {@code originalText} unchanged when it is not a Presto view, and falls back to the raw
     * {@code originalText} on ANY decode/parse failure (legacy parity).
     */
    private static String parseTrinoViewDefinition(String originalText) {
        if (originalText == null || !originalText.contains(PRESTO_VIEW_PREFIX)) {
            return originalText;
        }
        try {
            String base64String = originalText.substring(
                    originalText.indexOf(PRESTO_VIEW_PREFIX) + PRESTO_VIEW_PREFIX.length(),
                    originalText.lastIndexOf(PRESTO_VIEW_SUFFIX)).trim();
            byte[] decodedBytes = Base64.getDecoder().decode(base64String);
            String decodedString = new String(decodedBytes, StandardCharsets.UTF_8);
            JsonObject jsonObject = new Gson().fromJson(decodedString, JsonObject.class);
            if (jsonObject.has(PRESTO_VIEW_ORIGINAL_SQL_KEY)) {
                return jsonObject.get(PRESTO_VIEW_ORIGINAL_SQL_KEY).getAsString();
            }
        } catch (Exception e) {
            LOG.warn("Decoding Presto view definition failed", e);
        }
        return originalText;
    }
}
