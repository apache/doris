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

import com.google.protobuf.ByteString;
import com.google.protobuf.TextFormat;
import org.apache.logging.log4j.core.Layout;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.config.Node;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginAttribute;
import org.apache.logging.log4j.core.config.plugins.PluginFactory;
import org.apache.logging.log4j.core.layout.AbstractStringLayout;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.apache.logging.log4j.core.util.StringBuilderWriter;

import java.io.PrintWriter;
import java.nio.charset.Charset;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class LogUtils {

    public static final String STDOUT_LOG_MARKER = "StdoutLogger ";
    public static final String STDERR_LOG_MARKER = "StderrLogger ";
    public static final String CLOUD_UNIQUE_ID_MASK = "******";

    private static final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss,SSS");

    public static String maskCloudUniqueId(String cloudUniqueId) {
        return (cloudUniqueId == null || cloudUniqueId.isEmpty()) ? cloudUniqueId : CLOUD_UNIQUE_ID_MASK;
    }

    // Render MetaService protobufs and collections for logging without changing the RPC objects.
    public static String maskMetaServiceLog(Object obj) {
        if (obj == null) {
            return null;
        }
        String text = obj.toString();
        int len = text.length();
        StringBuilder sb = null;
        int copied = 0;
        for (int pos = 0; pos < len; pos++) {
            boolean credential = text.startsWith("ak", pos) || text.startsWith("sk", pos);
            int keyEnd;
            if (credential) {
                // Match whole field names, not suffixes such as "task".
                if (pos > 0 && Character.isJavaIdentifierPart(text.charAt(pos - 1))) {
                    continue;
                }
                keyEnd = pos + 2;
            } else if (text.startsWith("cloud_unique_id", pos)) {
                keyEnd = pos + "cloud_unique_id".length();
            } else if (text.startsWith("cloudUniqueId", pos)) {
                keyEnd = pos + "cloudUniqueId".length();
            } else {
                continue;
            }
            if (!credential && keyEnd < len && text.charAt(keyEnd) == 's') {
                keyEnd++;
            }

            // Protobuf maps render as key: "field" value: "...".
            if (pos > 0 && text.charAt(pos - 1) == '"' && keyEnd < len && text.charAt(keyEnd) == '"') {
                int value = skipWhitespace(text, keyEnd + 1);
                if (!text.startsWith("value", value)) {
                    continue;
                }
                keyEnd = value + 5;
            }
            int colon = skipWhitespace(text, keyEnd);
            if (colon >= len || text.charAt(colon) != ':') {
                continue;
            }
            int quote = skipWhitespace(text, colon + 1);
            if (quote >= len || text.charAt(quote) != '"') {
                continue;
            }
            int end = findClosingQuote(text, quote + 1);
            if (end <= quote + 1) {
                continue;
            }
            if (sb == null) {
                sb = new StringBuilder(len);
            }
            sb.append(text, copied, quote + 1);
            sb.append(credential ? maskAkSk(text.substring(quote + 1, end)) : CLOUD_UNIQUE_ID_MASK);
            copied = end;
            pos = end;
        }
        return sb == null ? text : sb.append(text, copied, len).toString();
    }

    private static String maskAkSk(String value) {
        // Apply the storage vault mask to the original characters, not their protobuf escapes.
        boolean escaped = value.indexOf('\\') >= 0;
        if (escaped) {
            try {
                value = TextFormat.unescapeBytes(value).toStringUtf8();
            } catch (TextFormat.InvalidEscapeSequenceException e) {
                return CLOUD_UNIQUE_ID_MASK;
            }
        }
        int len = value.length();
        int keep = len > 6 ? 6 : Math.max(0, len - 2);
        int left = (len - keep) / 2;
        String masked = "x".repeat(left) + value.substring(left, left + keep) + "x".repeat(len - keep - left);
        return escaped ? TextFormat.escapeBytes(ByteString.copyFromUtf8(masked)) : masked;
    }

    private static int skipWhitespace(String text, int index) {
        int len = text.length();
        while (index < len && Character.isWhitespace(text.charAt(index))) {
            index++;
        }
        return index;
    }

    private static int findClosingQuote(String text, int from) {
        int len = text.length();
        for (int i = from; i < len; i++) {
            char c = text.charAt(i);
            if (c == '\\') {
                i++;
            } else if (c == '"') {
                return i;
            } else if (c == '\n' || c == '\r') {
                // Protobuf escapes newlines in string values. Never pair quotes across fields.
                return -1;
            }
        }
        return -1;
    }

    private static String formattedTime() {
        LocalDateTime dateTime = LocalDateTime.now();
        return dateTime.format(TIME_FORMATTER);
    }

    // Developer should use `LogUtils.stdout` or `LogUtils.stderr`
    // instead of `System.out` and `System.err`.
    public static void stdout(String message) {
        System.out.println(STDOUT_LOG_MARKER + formattedTime() + " " + message);
    }

    public static void stderr(String message) {
        System.err.println(STDERR_LOG_MARKER + formattedTime() + " " + message);
    }

    // TODO: this custom layout is not used in the codebase, but it is a good example of how to create a custom layout
    // 1. Add log4j2.component.properties in fe/conf with content:
    //      log4j.layoutFactory=org.apache.doris.common.LogUtils$SingleLineExceptionLayout
    // 2. Change PatternLayout in Log4jConfig.java to SingleLineExceptionLayout
    @Plugin(name = "SingleLineExceptionLayout", category = Node.CATEGORY,
            elementType = Layout.ELEMENT_TYPE, printObject = true)
    public static class SingleLineExceptionLayout extends AbstractStringLayout {

        private final PatternLayout patternLayout;

        protected SingleLineExceptionLayout(PatternLayout patternLayout, Charset charset) {
            super(charset);
            this.patternLayout = patternLayout;
        }

        @Override
        public String toSerializable(LogEvent event) {
            StringBuilder result = new StringBuilder(patternLayout.toSerializable(event));

            if (event.getThrown() != null) {
                StringBuilderWriter sw = new StringBuilderWriter();
                event.getThrown().printStackTrace(new PrintWriter(sw));
                String stackTrace = sw.toString().replace("\n", " ").replace("\r", " ");
                result.append(stackTrace);
            }

            return result.toString();
        }

        @PluginFactory
        public static Layout<String> createLayout(
                @PluginAttribute(value = "pattern") String pattern,
                @PluginAttribute(value = "charset", defaultString = "UTF-8") Charset charset) {
            PatternLayout patternLayout = PatternLayout.newBuilder()
                    .withPattern(pattern)
                    .withCharset(charset)
                    .build();
            return new SingleLineExceptionLayout(patternLayout, charset);
        }
    }
}
