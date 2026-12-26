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

package org.apache.doris.cdcclient.service;

import org.apache.doris.job.cdc.DataSourceConfigKeys;

import org.apache.commons.lang3.StringUtils;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Validates replication resources and prepares publication membership for ALTER JOB. */
final class PostgresSourceValidator {

    static void validate(
            Connection conn,
            Map<String, String> sourceProperties,
            String jobId,
            String pgSchema,
            List<String> tableNames,
            boolean createJob)
            throws SQLException {
        String slotName = resolveSlotName(sourceProperties, jobId);
        String publicationName = resolvePublicationName(sourceProperties, jobId);
        // Pattern-match ownership: name equals the default = Doris-owned (auto); otherwise user.
        String defaultSlot = DataSourceConfigKeys.defaultSlotName(jobId);
        String defaultPub = DataSourceConfigKeys.defaultPublicationName(jobId);
        boolean slotUserProvided = !defaultSlot.equals(slotName);
        boolean pubUserProvided = !defaultPub.equals(publicationName);

        {
            boolean pubExists = publicationExists(conn, publicationName);
            if (!pubExists && pubUserProvided) {
                throw new IllegalArgumentException(
                        "publication does not exist: "
                                + publicationName
                                + ". Create it before starting the job or omit "
                                + DataSourceConfigKeys.PUBLICATION_NAME
                                + " to let Doris create one.");
            }
            if (pubExists) {
                List<String> missing =
                        findMissingTables(conn, publicationName, pgSchema, tableNames);
                if (!missing.isEmpty()) {
                    if (pubUserProvided) {
                        throw new IllegalArgumentException(
                                "publication "
                                        + publicationName
                                        + " is missing required tables: "
                                        + missing
                                        + ". Add them via ALTER PUBLICATION ... ADD TABLE before starting.");
                    } else {
                        throw new IllegalArgumentException(
                                "publication "
                                        + publicationName
                                        + " already exists but does not cover the configured"
                                        + " include_tables (missing: "
                                        + missing
                                        + "). Another Doris cluster may be using the same jobId."
                                        + " Please set "
                                        + DataSourceConfigKeys.PUBLICATION_NAME
                                        + " explicitly to avoid the conflict.");
                    }
                }
            }
            Boolean slotActive = queryReplicationSlotActive(conn, slotName);
            if (slotUserProvided && slotActive == null) {
                throw new IllegalArgumentException(
                        "replication slot does not exist: "
                                + slotName
                                + ". Create it before starting the job or omit "
                                + DataSourceConfigKeys.SLOT_NAME
                                + " to let Doris create one.");
            }
            if (createJob && !slotUserProvided && Boolean.TRUE.equals(slotActive)) {
                throw new IllegalArgumentException(
                        "replication slot "
                                + slotName
                                + " is active, held by another consumer. Another Doris"
                                + " cluster may be using the same jobId. Please set "
                                + DataSourceConfigKeys.SLOT_NAME
                                + " explicitly to avoid the conflict.");
            }
        }
    }

    static void ensurePublicationCoversTables(
            Connection conn,
            Map<String, String> properties,
            String jobId,
            String schema,
            List<String> tables)
            throws SQLException {
        String configured = properties.get(DataSourceConfigKeys.PUBLICATION_NAME);
        // Older jobs without a stored per-job name use the reader's legacy publication.
        String publication =
                StringUtils.isNotBlank(configured)
                        ? configured
                        : DataSourceConfigKeys.LEGACY_PUBLICATION_NAME;
        if (!publicationExists(conn, publication)) {
            throw new IllegalArgumentException("publication does not exist: " + publication);
        }
        List<String> missing = findMissingTables(conn, publication, schema, tables);
        if (missing.isEmpty()) {
            return;
        }
        if (!DataSourceConfigKeys.defaultPublicationName(jobId).equals(publication)) {
            throw new IllegalArgumentException(
                    "publication " + publication + " is missing required tables: " + missing);
        }
        List<String> qualified = new ArrayList<>();
        for (String table : missing) {
            qualified.add(quoteIdentifier(schema) + "." + quoteIdentifier(table));
        }
        // ADD preserves retained members and is safe to retry after a failed job-state update.
        try (Statement statement = conn.createStatement()) {
            statement.execute(
                    "ALTER PUBLICATION "
                            + quoteIdentifier(publication)
                            + " ADD TABLE "
                            + String.join(", ", qualified));
        }
    }

    private static String quoteIdentifier(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    private static String resolveSlotName(Map<String, String> config, String jobId) {
        String name = config.get(DataSourceConfigKeys.SLOT_NAME);
        return StringUtils.isNotBlank(name) ? name : DataSourceConfigKeys.defaultSlotName(jobId);
    }

    private static String resolvePublicationName(Map<String, String> config, String jobId) {
        String name = config.get(DataSourceConfigKeys.PUBLICATION_NAME);
        return StringUtils.isNotBlank(name)
                ? name
                : DataSourceConfigKeys.defaultPublicationName(jobId);
    }

    private static boolean publicationExists(Connection conn, String publicationName)
            throws SQLException {
        try (PreparedStatement ps =
                conn.prepareStatement("SELECT 1 FROM pg_publication WHERE pubname = ?")) {
            ps.setString(1, publicationName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static List<String> findMissingTables(
            Connection conn, String publicationName, String schema, List<String> tables)
            throws SQLException {
        Set<String> covered = new HashSet<>();
        try (PreparedStatement ps =
                conn.prepareStatement(
                        "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = ?")) {
            ps.setString(1, publicationName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    if (schema.equals(rs.getString(1))) {
                        covered.add(rs.getString(2));
                    }
                }
            }
        }
        List<String> missing = new ArrayList<>();
        for (String table : tables) {
            if (!covered.contains(table)) {
                missing.add(table);
            }
        }
        return missing;
    }

    /** Returns the slot's active flag, or null when the slot does not exist. */
    private static Boolean queryReplicationSlotActive(Connection conn, String slotName)
            throws SQLException {
        try (PreparedStatement ps =
                conn.prepareStatement(
                        "SELECT active FROM pg_replication_slots WHERE slot_name = ?")) {
            ps.setString(1, slotName);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return rs.getBoolean(1);
            }
        }
    }
}
