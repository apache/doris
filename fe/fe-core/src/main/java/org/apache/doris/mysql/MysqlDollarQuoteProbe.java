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

package org.apache.doris.mysql;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Recognizes the mysql CLI's startup capability check on one physical connection. */
public final class MysqlDollarQuoteProbe {
    private static final int MAX_SETUP_BYTES = 4 * 1024;
    private static final ByteBuffer PROBE = StandardCharsets.US_ASCII.encode("select $$");
    private static final ByteBuffer VERSION_COMMENT =
            StandardCharsets.US_ASCII.encode("select @@version_comment limit 1");
    private static final ByteBuffer SHOW_DATABASES = StandardCharsets.US_ASCII.encode("show databases");
    private static final ByteBuffer SHOW_TABLES = StandardCharsets.US_ASCII.encode("show tables");
    private static final Pattern VERSION = Pattern.compile(
            "([0-9]++)\\.([0-9]++)(?:\\.[0-9]++)*+(?:[-+][a-zA-Z0-9._+~-]++)?");

    // Recognize only simple session assignments, including the comma-separated --safe-updates
    // settings. Every assignment must be local, even after the first comma.
    private static final String SESSION_SCOPE = "(?:(?:SESSION|LOCAL)\\s+|@@(?:(?:SESSION|LOCAL)\\.)?)?";
    private static final String SESSION_VARIABLE = SESSION_SCOPE
            + "(?!(?:GLOBAL|PASSWORD|LDAP_ADMIN_PASSWORD|PROPERTY)\\b)[a-z_][\\w$]*";
    private static final String VALUE = "(?:[+-]?\\d+(?:\\.\\d+)?|\\w+|'[^';]*'|\"[^\";]*\")";
    private static final String ASSIGNMENT = "(?:@[\\w$]+|" + SESSION_VARIABLE + ")\\s*=\\s*" + VALUE;
    private static final String IDENTIFIER = "(?:[\\w$]+|`[\\w$.-]+`)";
    private static final String CHARSET_NAME = "(?:\\w+|'\\w+'|\"\\w+\")";
    private static final String NAMES_CLAUSE = "NAMES\\s+" + CHARSET_NAME + "(?:\\s+COLLATE\\s+" + CHARSET_NAME + ")?";
    private static final String CHARSET_CLAUSE = "(?:CHARSET|CHAR(?:ACTER)?\\s+SET)\\s+" + CHARSET_NAME;
    private static final Pattern SESSION_SETUP = Pattern.compile(
            "\\s*(?:USE\\s+" + IDENTIFIER + "(?:\\s*\\.\\s*" + IDENTIFIER + ")?"
                    + "|SET\\s+(?:" + NAMES_CLAUSE + "|" + CHARSET_CLAUSE + "|"
                    + ASSIGNMENT + "(?:\\s*,\\s*" + ASSIGNMENT + ")*+))\\s*+;?\\s*",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern COMMENT_OR_NUL = Pattern.compile("--|#|/\\*|\\*/|\\x00");

    private enum Stage {
        AWAITING_VERSION_COMMENT, AWAITING_DOLLAR_QUOTE, CLOSED
    }

    private Stage stage = Stage.AWAITING_VERSION_COMMENT;

    // Called for every command, with the buffer positioned just after the command byte.
    public boolean consume(MysqlCommand command, ByteBuffer payload, Map<String, String> attributes, boolean proxy) {
        if (stage == Stage.CLOSED) {
            return false;
        }
        if (proxy || !isProbingClient(attributes)) {
            stage = Stage.CLOSED;
            return false;
        }
        if (command == MysqlCommand.COM_QUERY && payload.equals(VERSION_COMMENT)) {
            // The same query can also be an --init-command before the CLI prints its banner.
            stage = Stage.AWAITING_DOLLAR_QUOTE;
            return false;
        }
        if (command == MysqlCommand.COM_QUERY && payload.equals(PROBE)) {
            boolean armed = stage == Stage.AWAITING_DOLLAR_QUOTE;
            stage = Stage.CLOSED;
            return armed;
        }
        // Initialization may continue before another banner. Business traffic, resets and user
        // changes end detection permanently, including on a CLI reconnect without an automatic probe.
        stage = isStartupCommand(command, payload) ? Stage.AWAITING_VERSION_COMMENT : Stage.CLOSED;
        return false;
    }

    private static boolean isStartupCommand(MysqlCommand command, ByteBuffer payload) {
        if (command != MysqlCommand.COM_QUERY) {
            return command == MysqlCommand.COM_INIT_DB || command == MysqlCommand.COM_FIELD_LIST;
        }
        if (payload.equals(SHOW_DATABASES) || payload.equals(SHOW_TABLES)) {
            return true;
        }
        // Avoid decoding a large first query twice after reconnect. It still runs as ordinary SQL.
        if (payload.remaining() > MAX_SETUP_BYTES) {
            return false;
        }
        CharBuffer sql = StandardCharsets.US_ASCII.decode(payload.duplicate());
        return SESSION_SETUP.matcher(sql).matches() && !COMMENT_OR_NUL.matcher(sql).find();
    }

    static boolean isProbingClient(Map<String, String> attributes) {
        if (!"mysql".equals(attributes.get("program_name")) || !"libmysql".equals(attributes.get("_client_name"))) {
            return false;
        }
        String version = attributes.get("_client_version");
        if (version == null) {
            return false;
        }
        Matcher parts = VERSION.matcher(version);
        if (!parts.matches()) {
            return false;
        }
        try {
            int major = Integer.parseInt(version, parts.start(1), parts.end(1), 10);
            int minor = Integer.parseInt(version, parts.start(2), parts.end(2), 10);
            return major > 8 || (major == 8 && minor >= 1);
        } catch (NumberFormatException overflow) {
            return false;
        }
    }
}
