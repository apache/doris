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

package org.apache.doris.filesystem.spi;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Provider-neutral glob helpers for object-storage keys.
 */
public final class ObjectStorageGlob {

    private static final int MAX_EXPANDED_GLOB_LIST_PREFIXES = 256;
    private static final Comparator<String> UTF8_BINARY_ORDER = ObjectStorageGlob::compareUtf8Binary;
    private static final Pattern NUMERIC_RANGE_PATTERN = Pattern.compile("-?\\d+\\.\\.-?\\d+");
    private static final Pattern NUMERIC_RANGE_ALTERNATIVE = Pattern.compile("(-?\\d+)\\.\\.(-?\\d+)");

    private ObjectStorageGlob() {
    }

    /**
     * Returns the longest key prefix that contains no glob metacharacters.
     */
    public static String longestNonGlobPrefix(String globPattern) {
        int earliest = globPattern.length();
        for (char c : new char[]{'*', '?', '[', '{', '\\'}) {
            int idx = globPattern.indexOf(c);
            if (idx >= 0 && idx < earliest) {
                earliest = idx;
            }
        }
        return globPattern.substring(0, earliest);
    }

    /**
     * Returns object-store list prefixes that are safe to push down for a glob pattern.
     *
     * <p>Unlike {@link #longestNonGlobPrefix(String)}, this expands bounded glob constructs
     * ({@code {...}} alternation and positive {@code [...]} character classes) before the first
     * unbounded wildcard. For example,
     * {@code date=2025-{0[3-9],1[0-2]}-01/mp_id=8/*} becomes concrete date prefixes instead
     * of one broad {@code date=2025-} scan. If expansion would be too large or unsafe, it
     * falls back to the conservative longest static prefix.
     */
    public static List<String> expandedGlobListPrefixes(String globPattern) {
        return expandedGlobListPrefixes(globPattern, UTF8_BINARY_ORDER);
    }

    /** Returns safe list prefixes sorted in the provider's key order. */
    public static List<String> expandedGlobListPrefixes(String globPattern, Comparator<String> keyOrder) {
        List<String> prefixes = expandGlobListPrefixes(globPattern, true);
        if (prefixes == null) {
            return List.of(longestNonGlobPrefix(globPattern));
        }
        List<String> sorted = new ArrayList<>(prefixes);
        sorted.sort(keyOrder);
        return sorted;
    }

    /** Expands complete candidate keys without prefix compaction, using the caller's bound. */
    static List<String> expandGlobKeys(String globPattern, int maxExpansions) {
        if (maxExpansions <= 0 || countExpandedKeys(globPattern, maxExpansions) < 0) {
            return null;
        }
        return expandDeterministicKeys(globPattern, maxExpansions);
    }

    private static List<String> expandGlobListPrefixes(String globPattern, boolean allowPartialPrefix) {
        List<String> prefixes = new ArrayList<>();
        prefixes.add("");
        int i = 0;
        while (i < globPattern.length()) {
            char c = globPattern.charAt(i);
            if (c == '*' || c == '?') {
                return allowPartialPrefix ? compactPrefixes(prefixes) : null;
            }
            if (c == '\\') {
                if (i + 1 < globPattern.length()) {
                    appendLiteral(prefixes, String.valueOf(globPattern.charAt(i + 1)));
                    i += 2;
                } else {
                    appendLiteral(prefixes, String.valueOf(c));
                    i++;
                }
                continue;
            }
            if (c == '[') {
                GroupExpansion charClass = expandCharacterClass(globPattern, i, MAX_EXPANDED_GLOB_LIST_PREFIXES);
                if (charClass == null) {
                    return allowPartialPrefix ? compactPrefixes(prefixes) : null;
                }
                prefixes = appendAlternativesForList(prefixes, charClass.values());
                if (prefixes == null) {
                    return null;
                }
                i = charClass.nextIndex();
                continue;
            }
            if (c == '{') {
                GroupExpansion brace = expandBraceGroupForList(globPattern, i);
                if (brace == null) {
                    return allowPartialPrefix ? compactPrefixes(prefixes) : null;
                }
                prefixes = appendAlternativesForList(prefixes, brace.values());
                if (prefixes == null) {
                    return null;
                }
                i = brace.nextIndex();
                continue;
            }
            int literalStart = i;
            while (i < globPattern.length()) {
                char ch = globPattern.charAt(i);
                if (ch == '*' || ch == '?' || ch == '\\' || ch == '[' || ch == '{') {
                    break;
                }
                i++;
            }
            appendLiteral(prefixes, globPattern.substring(literalStart, i));
        }
        // Complete brace arms must retain distinct values until the surrounding suffix is appended.
        return allowPartialPrefix ? compactPrefixes(prefixes) : prefixes;
    }

    /**
     * Counts the total expanded candidate keys without allocating strings.
     * Returns {@code -1} if the pattern is non-deterministic, uses unsupported syntax,
     * or exceeds {@code maxExpansions}.
     */
    private static int countExpandedKeys(String globPattern, int maxExpansions) {
        int total = 1;
        int i = 0;
        while (i < globPattern.length()) {
            char c = globPattern.charAt(i);
            if (c == '*' || c == '?') {
                return -1;
            }
            if (c == '\\') {
                i += (i + 1 < globPattern.length()) ? 2 : 1;
                continue;
            }
            if (c == '[') {
                GroupCount charClass = countCharacterClass(globPattern, i, maxExpansions / total);
                if (charClass == null) {
                    return -1;
                }
                total *= charClass.count();
                i = charClass.nextIndex();
                continue;
            }
            if (c == '{') {
                GroupCount brace = countBraceGroup(globPattern, i, maxExpansions / total);
                if (brace == null) {
                    return -1;
                }
                total *= brace.count();
                i = brace.nextIndex();
                continue;
            }
            i++;
        }
        return total;
    }

    private static List<String> expandDeterministicKeys(String globPattern, int maxExpansions) {
        List<String> expanded = new ArrayList<>();
        expanded.add("");
        int i = 0;
        while (i < globPattern.length()) {
            char c = globPattern.charAt(i);
            if (c == '*' || c == '?') {
                return null;
            }
            if (c == '\\') {
                if (i + 1 < globPattern.length()) {
                    appendLiteral(expanded, String.valueOf(globPattern.charAt(i + 1)));
                    i += 2;
                } else {
                    appendLiteral(expanded, String.valueOf(c));
                    i++;
                }
                continue;
            }
            if (c == '[') {
                GroupExpansion charClass = expandCharacterClass(globPattern, i, maxExpansions / expanded.size());
                if (charClass == null) {
                    return null;
                }
                expanded = appendAlternatives(expanded, charClass.values());
                i = charClass.nextIndex();
                continue;
            }
            if (c == '{') {
                GroupExpansion brace = expandBraceGroupForKeys(globPattern, i, maxExpansions / expanded.size());
                if (brace == null) {
                    return null;
                }
                expanded = appendAlternatives(expanded, brace.values());
                i = brace.nextIndex();
                continue;
            }
            int literalStart = i;
            while (i < globPattern.length()) {
                char ch = globPattern.charAt(i);
                if (ch == '*' || ch == '?' || ch == '\\' || ch == '[' || ch == '{') {
                    break;
                }
                i++;
            }
            appendLiteral(expanded, globPattern.substring(literalStart, i));
        }
        return expanded;
    }

    private static void appendLiteral(List<String> candidates, String literal) {
        for (int i = 0; i < candidates.size(); i++) {
            candidates.set(i, candidates.get(i) + literal);
        }
    }

    private static List<String> appendAlternativesForList(List<String> prefixes, List<String> alternatives) {
        if ((long) prefixes.size() * alternatives.size() > MAX_EXPANDED_GLOB_LIST_PREFIXES) {
            return null;
        }
        return appendAlternatives(prefixes, alternatives);
    }

    private static List<String> appendAlternatives(List<String> candidates, List<String> alternatives) {
        List<String> expanded = new ArrayList<>(candidates.size() * alternatives.size());
        for (String candidate : candidates) {
            for (String alternative : alternatives) {
                expanded.add(candidate + alternative);
            }
        }
        return expanded;
    }

    private static boolean isUnsupportedCharacterClass(String globPattern, int start, int closeIndex) {
        char first = globPattern.charAt(start);
        if (first == '!' || first == '^' || containsSurrogate(globPattern, start, closeIndex)) {
            return true;
        }
        String content = globPattern.substring(start, closeIndex);
        // Escaped endpoints and Java regex intersections ('&&') alter class semantics in
        // Pattern.compile; decline expansion and keep a conservative LIST prefix instead.
        return content.indexOf('\\') >= 0 || content.contains("&&");
    }

    private static boolean crossesSurrogateBlock(char low, char high) {
        // A range crossing the UTF-16 surrogate block produces lone surrogates that HTTP
        // UTF-8 encoders replace with '?', which would HEAD a different object key.
        return low <= Character.MAX_SURROGATE && high >= Character.MIN_SURROGATE;
    }

    private static GroupCount countCharacterClass(String globPattern, int openIndex, int maxValues) {
        int closeIndex = findClosingBracket(globPattern, openIndex);
        if (closeIndex < 0 || closeIndex == openIndex + 1) {
            return null;
        }
        int i = openIndex + 1;
        if (isUnsupportedCharacterClass(globPattern, i, closeIndex)) {
            return null;
        }
        int count = 0;
        while (i < closeIndex) {
            char current = globPattern.charAt(i);
            if (i + 2 < closeIndex && globPattern.charAt(i + 1) == '-') {
                char rangeEnd = globPattern.charAt(i + 2);
                char low = current <= rangeEnd ? current : rangeEnd;
                char high = current <= rangeEnd ? rangeEnd : current;
                if (crossesSurrogateBlock(low, high)) {
                    return null;
                }
                int rangeCount = (high - low) + 1;
                if (rangeCount > maxValues - count) {
                    return null;
                }
                count += rangeCount;
                i += 3;
                continue;
            }
            if (count >= maxValues) {
                return null;
            }
            count++;
            i++;
        }
        return new GroupCount(count, closeIndex + 1);
    }

    private static GroupExpansion expandCharacterClass(String globPattern, int openIndex, int maxValues) {
        int closeIndex = findClosingBracket(globPattern, openIndex);
        if (closeIndex < 0 || closeIndex == openIndex + 1) {
            return null;
        }
        int i = openIndex + 1;
        if (isUnsupportedCharacterClass(globPattern, i, closeIndex)) {
            return null;
        }
        List<String> values = new ArrayList<>();
        while (i < closeIndex) {
            char current = globPattern.charAt(i);
            if (i + 2 < closeIndex && globPattern.charAt(i + 1) == '-') {
                char rangeEnd = globPattern.charAt(i + 2);
                char low = current <= rangeEnd ? current : rangeEnd;
                char high = current <= rangeEnd ? rangeEnd : current;
                if (crossesSurrogateBlock(low, high)) {
                    return null;
                }
                int rangeCount = (high - low) + 1;
                if (rangeCount > maxValues - values.size()) {
                    return null;
                }
                int step = current <= rangeEnd ? 1 : -1;
                for (int ch = current; step > 0 ? ch <= rangeEnd : ch >= rangeEnd; ch += step) {
                    values.add(String.valueOf((char) ch));
                }
                i += 3;
                continue;
            }
            if (values.size() >= maxValues) {
                return null;
            }
            values.add(String.valueOf(current));
            i++;
        }
        return new GroupExpansion(values, closeIndex + 1);
    }

    private static int findClosingBracket(String globPattern, int openIndex) {
        for (int i = openIndex + 1; i < globPattern.length(); i++) {
            char c = globPattern.charAt(i);
            if (c == '\\') {
                i++;
                continue;
            }
            if (c == ']') {
                return i;
            }
        }
        return -1;
    }

    private static boolean containsSurrogate(String text, int start, int end) {
        for (int i = start; i < end; i++) {
            if (Character.isSurrogate(text.charAt(i))) {
                return true;
            }
        }
        return false;
    }

    private static GroupCount countBraceGroup(String globPattern, int openIndex, int maxValues) {
        int closeIndex = findClosingBrace(globPattern, openIndex);
        if (closeIndex < 0) {
            return null;
        }
        List<String> alternatives = splitBraceAlternatives(
                globPattern.substring(openIndex + 1, closeIndex));
        if (alternatives.isEmpty()) {
            return null;
        }
        boolean isMixed = alternatives.size() > 1;
        int count = 0;
        for (String alternative : alternatives) {
            int remaining = maxValues - count;
            if (remaining <= 0) {
                return null;
            }
            Matcher range = numericRangeMatcher(alternative, isMixed);
            int alternativeCount = range != null
                    ? numericRangeCardinality(range, remaining)
                    : countExpandedKeys(alternative, remaining);
            if (alternativeCount < 0) {
                return null;
            }
            count += alternativeCount;
        }
        return new GroupCount(count, closeIndex + 1);
    }

    private static GroupExpansion expandBraceGroupForList(String globPattern, int openIndex) {
        int closeIndex = findClosingBrace(globPattern, openIndex);
        if (closeIndex < 0) {
            return null;
        }
        List<String> alternatives = splitBraceAlternatives(
                globPattern.substring(openIndex + 1, closeIndex));
        if (alternatives.isEmpty()) {
            return null;
        }
        List<String> values = new ArrayList<>();
        for (String alternative : alternatives) {
            if (containsNumericRange(alternative)) {
                return null;
            }
            List<String> expandedAlternative = expandGlobListPrefixes(alternative, false);
            if (expandedAlternative == null) {
                return null;
            }
            values.addAll(expandedAlternative);
            if (values.size() > MAX_EXPANDED_GLOB_LIST_PREFIXES) {
                return null;
            }
        }
        return new GroupExpansion(values, closeIndex + 1);
    }

    private static GroupExpansion expandBraceGroupForKeys(String globPattern, int openIndex, int maxValues) {
        int closeIndex = findClosingBrace(globPattern, openIndex);
        if (closeIndex < 0) {
            return null;
        }
        List<String> alternatives = splitBraceAlternatives(
                globPattern.substring(openIndex + 1, closeIndex));
        if (alternatives.isEmpty()) {
            return null;
        }
        boolean isMixed = alternatives.size() > 1;
        List<String> values = new ArrayList<>();
        for (String alternative : alternatives) {
            int remaining = maxValues - values.size();
            if (remaining <= 0) {
                return null;
            }
            Matcher range = numericRangeMatcher(alternative, isMixed);
            if (range != null) {
                if (!appendNumericRangeValues(range, remaining, values)) {
                    return null;
                }
                continue;
            }
            List<String> expandedAlternative = expandDeterministicKeys(alternative, remaining);
            if (expandedAlternative == null) {
                return null;
            }
            values.addAll(expandedAlternative);
        }
        return new GroupExpansion(values, closeIndex + 1);
    }

    private static int findClosingBrace(String globPattern, int openIndex) {
        int depth = 0;
        for (int i = openIndex; i < globPattern.length(); i++) {
            char c = globPattern.charAt(i);
            if (c == '\\') {
                i++;
                continue;
            }
            if (c == '[') {
                int closeBracket = findClosingBracket(globPattern, i);
                if (closeBracket >= 0) {
                    i = closeBracket;
                    continue;
                }
            }
            if (c == '{') {
                depth++;
            } else if (c == '}') {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
        }
        return -1;
    }

    private static List<String> splitBraceAlternatives(String content) {
        List<String> alternatives = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < content.length(); i++) {
            char c = content.charAt(i);
            if (c == '\\') {
                i++;
                continue;
            }
            if (c == '[') {
                int closeBracket = findClosingBracket(content, i);
                if (closeBracket >= 0) {
                    i = closeBracket;
                    continue;
                }
            }
            if (c == '{') {
                depth++;
            } else if (c == '}') {
                if (depth == 0) {
                    return Collections.emptyList();
                }
                depth--;
            } else if (c == ',' && depth == 0) {
                alternatives.add(content.substring(start, i));
                start = i + 1;
            }
        }
        if (depth != 0) {
            return Collections.emptyList();
        }
        alternatives.add(content.substring(start));
        return alternatives;
    }

    private static List<String> compactPrefixes(List<String> prefixes) {
        List<String> sorted = new ArrayList<>(prefixes);
        sorted.sort(UTF8_BINARY_ORDER);
        List<String> compact = new ArrayList<>();
        for (String prefix : sorted) {
            if (prefix.isEmpty()) {
                return List.of("");
            }
            boolean covered = false;
            for (String existing : compact) {
                if (prefix.startsWith(existing)) {
                    covered = true;
                    break;
                }
            }
            if (!covered) {
                compact.add(prefix);
            }
        }
        return compact;
    }

    /**
     * Compares object keys by unsigned UTF-8 byte order, matching S3 listing order.
     */
    public static int compareUtf8Binary(String left, String right) {
        byte[] leftBytes = left.getBytes(StandardCharsets.UTF_8);
        byte[] rightBytes = right.getBytes(StandardCharsets.UTF_8);
        int commonLength = Math.min(leftBytes.length, rightBytes.length);
        for (int i = 0; i < commonLength; i++) {
            int result = Integer.compare(
                    Byte.toUnsignedInt(leftBytes[i]), Byte.toUnsignedInt(rightBytes[i]));
            if (result != 0) {
                return result;
            }
        }
        return Integer.compare(leftBytes.length, rightBytes.length);
    }

    /**
     * Expands bounded {N..M} numeric ranges inside brace groups into comma-separated alternatives.
     */
    public static String expandNumericRanges(String pattern) {
        if (pattern.indexOf('{') < 0) {
            return pattern;
        }
        StringBuilder expanded = new StringBuilder();
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '\\') {
                expanded.append(c);
                if (i + 1 < pattern.length()) {
                    expanded.append(pattern.charAt(++i));
                }
            } else if (c == '[') {
                int closeIndex = findClosingBracket(pattern, i);
                if (closeIndex >= 0) {
                    expanded.append(pattern, i, closeIndex + 1);
                    i = closeIndex;
                } else {
                    expanded.append(c);
                }
            } else if (c == '{') {
                int closeIndex = findClosingBrace(pattern, i);
                if (closeIndex >= 0) {
                    expanded.append('{')
                            .append(expandNumericBraceGroup(pattern.substring(i + 1, closeIndex)))
                            .append('}');
                    i = closeIndex;
                } else {
                    expanded.append(c);
                }
            } else {
                expanded.append(c);
            }
        }
        return expanded.toString();
    }

    private static String expandNumericBraceGroup(String content) {
        List<String> segments = splitBraceAlternatives(content);
        boolean isMixed = segments.size() > 1;
        LinkedHashSet<String> values = new LinkedHashSet<>();
        for (String segment : segments) {
            Matcher range = numericRangeMatcher(segment, isMixed);
            if (range == null) {
                values.add(expandNumericRanges(segment));
                if (values.size() > MAX_EXPANDED_GLOB_LIST_PREFIXES) {
                    return content;
                }
            } else {
                // Keep LIST numeric-range normalization limited to signed 64-bit bounds;
                // ranges beyond Long.MAX_VALUE stay unexpanded for LIST and match via BigInteger regex.
                try {
                    Long.parseLong(range.group(1));
                    Long.parseLong(range.group(2));
                } catch (NumberFormatException e) {
                    return content;
                }
                if (!appendNumericRangeValues(
                        range, MAX_EXPANDED_GLOB_LIST_PREFIXES - values.size(), values)) {
                    return content;
                }
            }
        }
        return String.join(",", values);
    }

    private static Matcher numericRangeMatcher(String alternative, boolean isMixed) {
        Matcher matcher = NUMERIC_RANGE_ALTERNATIVE.matcher(isMixed ? alternative.trim() : alternative);
        if (!matcher.matches() || (!isMixed
                && (matcher.group(1).startsWith("-") || matcher.group(2).startsWith("-")))) {
            return null;
        }
        return matcher;
    }

    private static boolean containsNumericRange(String text) {
        return NUMERIC_RANGE_PATTERN.matcher(text).find();
    }

    private static int numericRangeCardinality(Matcher range, int maxValues) {
        if (maxValues <= 0) {
            return -1;
        }
        BigInteger from = new BigInteger(range.group(1));
        BigInteger to = new BigInteger(range.group(2));
        BigInteger cardinality = from.subtract(to).abs().add(BigInteger.ONE);
        if (cardinality.compareTo(BigInteger.valueOf(maxValues)) > 0) {
            return -1;
        }
        return cardinality.intValueExact();
    }

    private static boolean appendNumericRangeValues(
            Matcher range, int maxValues, Collection<String> out) {
        int count = numericRangeCardinality(range, maxValues);
        if (count < 0) {
            return false;
        }
        String fromText = range.group(1);
        String toText = range.group(2);
        BigInteger current = new BigInteger(fromText);
        BigInteger to = new BigInteger(toText);
        BigInteger step = current.compareTo(to) <= 0 ? BigInteger.ONE : BigInteger.ONE.negate();
        boolean zeroPad = hasLeadingZero(fromText) || hasLeadingZero(toText);
        int width = Math.max(digitWidth(fromText), digitWidth(toText));
        for (int i = 0; i < count; i++, current = current.add(step)) {
            out.add(formatRangeValue(current, width, zeroPad));
        }
        return true;
    }

    private static boolean hasLeadingZero(String value) {
        String digits = value.startsWith("-") ? value.substring(1) : value;
        return digits.length() > 1 && digits.charAt(0) == '0';
    }

    private static int digitWidth(String value) {
        return value.startsWith("-") ? value.length() - 1 : value.length();
    }

    private static String formatRangeValue(BigInteger value, int width, boolean zeroPad) {
        String text = value.toString();
        if (!zeroPad) {
            return text;
        }
        boolean negative = value.signum() < 0;
        String digits = negative ? text.substring(1) : text;
        String paddedDigits = leftPadWithZeros(digits, width);
        return negative ? "-" + paddedDigits : paddedDigits;
    }

    /**
     * Translates a Java NIO glob pattern to a regex matched against raw object keys.
     */
    public static String globToRegex(String glob) {
        StringBuilder sb = new StringBuilder("^");
        appendGlobRegex(sb, glob);
        sb.append('$');
        return sb.toString();
    }

    private static void appendGlobRegex(StringBuilder sb, String glob) {
        boolean inClass = false;
        boolean inGroup = false;
        int i = 0;
        while (i < glob.length()) {
            char c = glob.charAt(i);
            if (c == '\\') {
                if (i + 1 < glob.length()) {
                    sb.append(Pattern.quote(String.valueOf(glob.charAt(i + 1))));
                    i += 2;
                } else {
                    sb.append("\\\\");
                    i++;
                }
                continue;
            }
            if (inClass) {
                if (c == ']') {
                    inClass = false;
                    sb.append(']');
                } else if (c == '\\' || c == '[') {
                    sb.append('\\').append(c);
                } else {
                    sb.append(c);
                }
                i++;
                continue;
            }
            switch (c) {
                case '*':
                    if (i + 1 < glob.length() && glob.charAt(i + 1) == '*') {
                        sb.append(".*");
                        i += 2;
                    } else {
                        sb.append("[^/]*");
                        i++;
                    }
                    break;
                case '?':
                    sb.append("[^/]");
                    i++;
                    break;
                case '[':
                    inClass = true;
                    sb.append('[');
                    i++;
                    if (i < glob.length() && glob.charAt(i) == '!') {
                        sb.append('^');
                        i++;
                    }
                    break;
                case '{':
                    int closeIndex = findClosingBrace(glob, i);
                    if (closeIndex >= 0) {
                        appendBraceGroupRegex(sb, glob.substring(i + 1, closeIndex));
                        i = closeIndex + 1;
                        break;
                    }
                    inGroup = true;
                    sb.append("(?:");
                    i++;
                    break;
                case '}':
                    inGroup = false;
                    sb.append(')');
                    i++;
                    break;
                case ',':
                    if (inGroup) {
                        sb.append('|');
                    } else {
                        sb.append(',');
                    }
                    i++;
                    break;
                default:
                    if ("\\.^$|+()".indexOf(c) >= 0) {
                        sb.append('\\').append(c);
                    } else {
                        sb.append(c);
                    }
                    i++;
                    break;
            }
        }
    }

    private static void appendBraceGroupRegex(StringBuilder sb, String content) {
        List<String> alternatives = splitBraceAlternatives(content);
        if (alternatives.isEmpty()) {
            sb.append("(?:)");
            return;
        }
        boolean isMixed = alternatives.size() > 1;
        sb.append("(?:");
        for (int i = 0; i < alternatives.size(); i++) {
            if (i > 0) {
                sb.append('|');
            }
            String rangeRegex = numericRangeRegex(alternatives.get(i), isMixed);
            if (rangeRegex != null) {
                sb.append(rangeRegex);
            } else {
                appendGlobRegex(sb, alternatives.get(i));
            }
        }
        sb.append(')');
    }

    private static String numericRangeRegex(String alternative, boolean isMixed) {
        Matcher matcher = numericRangeMatcher(alternative, isMixed);
        if (matcher == null) {
            return null;
        }
        String fromText = matcher.group(1);
        String toText = matcher.group(2);
        BigInteger from = new BigInteger(fromText);
        BigInteger to = new BigInteger(toText);
        BigInteger min = from.min(to);
        BigInteger max = from.max(to);
        boolean zeroPad = hasLeadingZero(fromText) || hasLeadingZero(toText);
        int width = Math.max(digitWidth(fromText), digitWidth(toText));

        List<String> alternatives = new ArrayList<>();
        if (min.signum() < 0) {
            BigInteger negativeUpper = max.min(BigInteger.ONE.negate());
            alternatives.add("-" + unsignedRangeRegex(
                    negativeUpper.abs(), min.abs(), width, zeroPad));
        }
        if (min.signum() <= 0 && max.signum() >= 0) {
            alternatives.add(zeroPad ? repeatDigit('0', width) : "0");
        }
        if (max.signum() > 0) {
            alternatives.add(unsignedRangeRegex(
                    min.max(BigInteger.ONE), max, width, zeroPad));
        }
        return joinRegexAlternatives(alternatives);
    }

    private static String unsignedRangeRegex(BigInteger from, BigInteger to,
            int width, boolean zeroPad) {
        if (zeroPad) {
            return sameLengthRangeRegex(leftPadWithZeros(from.toString(), width),
                    leftPadWithZeros(to.toString(), width));
        }
        List<String> alternatives = new ArrayList<>();
        int minLength = from.toString().length();
        int maxLength = to.toString().length();
        for (int length = minLength; length <= maxLength; length++) {
            BigInteger low = from.max(minValueForLength(length));
            BigInteger high = to.min(maxValueForLength(length));
            if (low.compareTo(high) <= 0) {
                alternatives.add(sameLengthRangeRegex(low.toString(), high.toString()));
            }
        }
        return joinRegexAlternatives(alternatives);
    }

    private static BigInteger minValueForLength(int length) {
        if (length == 1) {
            return BigInteger.ZERO;
        }
        return BigInteger.TEN.pow(length - 1);
    }

    private static BigInteger maxValueForLength(int length) {
        return BigInteger.TEN.pow(length).subtract(BigInteger.ONE);
    }

    private static String sameLengthRangeRegex(String low, String high) {
        if (low.isEmpty()) {
            return "";
        }
        if (low.equals(high)) {
            return low;
        }
        if (isAll(low, '0') && isAll(high, '9')) {
            return digitRepeat(low.length());
        }

        char lowFirst = low.charAt(0);
        char highFirst = high.charAt(0);
        String lowRest = low.substring(1);
        String highRest = high.substring(1);
        if (lowFirst == highFirst) {
            return lowFirst + sameLengthRangeRegex(lowRest, highRest);
        }
        int restLength = low.length() - 1;

        List<String> alternatives = new ArrayList<>();
        alternatives.add(lowFirst + sameLengthRangeRegex(
                lowRest, repeatDigit('9', restLength)));
        if (lowFirst + 1 <= highFirst - 1) {
            alternatives.add(digitClass((char) (lowFirst + 1), (char) (highFirst - 1))
                    + digitRepeat(restLength));
        }
        alternatives.add(highFirst + sameLengthRangeRegex(
                repeatDigit('0', restLength), highRest));
        return joinRegexAlternatives(alternatives);
    }

    private static boolean isAll(String value, char expected) {
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) != expected) {
                return false;
            }
        }
        return true;
    }

    private static String leftPadWithZeros(String value, int width) {
        if (value.length() >= width) {
            return value;
        }
        return repeatDigit('0', width - value.length()) + value;
    }

    private static String digitClass(char from, char to) {
        if (from == to) {
            return String.valueOf(from);
        }
        return "[" + from + "-" + to + "]";
    }

    private static String digitRepeat(int count) {
        if (count == 0) {
            return "";
        }
        if (count == 1) {
            return "\\d";
        }
        return "\\d{" + count + "}";
    }

    private static String repeatDigit(char digit, int count) {
        StringBuilder sb = new StringBuilder(count);
        for (int i = 0; i < count; i++) {
            sb.append(digit);
        }
        return sb.toString();
    }

    private static String joinRegexAlternatives(List<String> alternatives) {
        if (alternatives.size() == 1) {
            return alternatives.get(0);
        }
        return "(?:" + String.join("|", alternatives) + ")";
    }

    private record GroupCount(int count, int nextIndex) {}

    private record GroupExpansion(List<String> values, int nextIndex) {}
}
