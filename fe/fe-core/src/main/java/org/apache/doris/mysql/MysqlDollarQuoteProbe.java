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
    public static final String SQL = "select $$";
    private static final byte[] PROBE = SQL.getBytes(StandardCharsets.US_ASCII);
    private static final byte[] VERSION_COMMENT =
            "select @@version_comment limit 1".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] SHOW_DATABASES = "show databases".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] SHOW_TABLES = "show tables".getBytes(StandardCharsets.US_ASCII);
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
    private static final Pattern SESSION_SETUP = Pattern.compile(
            "\\s*(?:USE\\s+" + IDENTIFIER + "(?:\\s*\\.\\s*" + IDENTIFIER + ")?"
                    + "|SET\\s+(?:" + NAMES_CLAUSE + "|CHAR\\s*SET\\s+" + CHARSET_NAME + "|"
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
        if (command == MysqlCommand.COM_QUERY && matches(payload, VERSION_COMMENT)) {
            // The same query can also be an --init-command before the CLI prints its banner.
            stage = Stage.AWAITING_DOLLAR_QUOTE;
            return false;
        }
        if (command == MysqlCommand.COM_QUERY && matches(payload, PROBE)) {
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
        if (matches(payload, SHOW_DATABASES) || matches(payload, SHOW_TABLES)) {
            return true;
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

    private static boolean matches(ByteBuffer payload, byte[] expected) {
        if (payload.remaining() != expected.length) {
            return false;
        }
        for (int i = 0; i < expected.length; i++) {
            if (payload.get(payload.position() + i) != expected[i]) {
                return false;
            }
        }
        return true;
    }
}
