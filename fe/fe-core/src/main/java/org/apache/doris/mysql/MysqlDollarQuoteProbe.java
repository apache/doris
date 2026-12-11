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
    private static final Pattern VERSION = Pattern.compile(
            "([0-9]++)\\.([0-9]++)(?:\\.[0-9]++)*+(?:[-+][a-zA-Z0-9._+~-]++)?");

    private enum Stage {
        AWAITING_VERSION_COMMENT, AWAITING_DOLLAR_QUOTE, CLOSED
    }

    private Stage stage = Stage.AWAITING_VERSION_COMMENT;

    // Called for every command, with the buffer positioned just after the command byte.
    public boolean consume(MysqlCommand command, ByteBuffer payload, Map<String, String> attributes, boolean proxy) {
        if (stage == Stage.CLOSED) {
            return false;
        }
        if (command == MysqlCommand.COM_CHANGE_USER || command == MysqlCommand.COM_RESET_CONNECTION) {
            stage = Stage.CLOSED;
            return false;
        }
        if (stage == Stage.AWAITING_DOLLAR_QUOTE) {
            stage = Stage.CLOSED;
            return !proxy && command == MysqlCommand.COM_QUERY && matches(payload, PROBE)
                    && isProbingClient(attributes);
        }
        // Init commands and completion queries can precede the version banner.
        if (!proxy && command == MysqlCommand.COM_QUERY && matches(payload, VERSION_COMMENT)
                && isProbingClient(attributes)) {
            stage = Stage.AWAITING_DOLLAR_QUOTE;
        }
        return false;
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
