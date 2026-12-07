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

package org.apache.doris.sqlparser.spark;

import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.IntStream;
import org.antlr.v4.runtime.misc.Interval;

/**
 * Case-insensitive CharStream wrapper that uppercases lookahead code points while preserving
 * original character case in {@link #getText(Interval)}.
 */
final class SparkUpperCaseCharStream implements CharStream {
    private final CharStream wrapped;

    private SparkUpperCaseCharStream(CharStream wrapped) {
        this.wrapped = wrapped;
    }

    /**
     * Avoid copying strings whose UTF-16 indices already equal code-point indices.
     * Strings containing surrogates keep ANTLR's code-point stream and indexing semantics.
     */
    static CharStream fromString(String input) {
        for (int index = 0; index < input.length(); index++) {
            if (Character.isSurrogate(input.charAt(index))) {
                return new SparkUpperCaseCharStream(CharStreams.fromString(input));
            }
        }
        return new UpperCaseStringStream(input);
    }

    @Override
    public String getText(Interval interval) {
        return wrapped.getText(interval);
    }

    @Override
    public void consume() {
        wrapped.consume();
    }

    @Override
    public int LA(int i) {
        return toUpperCase(wrapped.LA(i));
    }

    private static int toUpperCase(int codePoint) {
        if (codePoint >= 'a' && codePoint <= 'z') {
            return codePoint - ('a' - 'A');
        }
        if (codePoint == 0 || codePoint == IntStream.EOF) {
            return codePoint;
        }
        return Character.toUpperCase(codePoint);
    }

    @Override
    public int mark() {
        return wrapped.mark();
    }

    @Override
    public void release(int marker) {
        wrapped.release(marker);
    }

    @Override
    public int index() {
        return wrapped.index();
    }

    @Override
    public void seek(int index) {
        wrapped.seek(index);
    }

    @Override
    public int size() {
        return wrapped.size();
    }

    @Override
    public String getSourceName() {
        return wrapped.getSourceName();
    }

    private static final class UpperCaseStringStream implements CharStream {
        private final String input;
        private int position;

        UpperCaseStringStream(String input) {
            this.input = input;
        }

        @Override
        public String getText(Interval interval) {
            int start = Math.min(interval.a, input.length());
            int length = Math.min(interval.b - interval.a + 1, input.length() - start);
            if (length <= 0) {
                return "";
            }
            return input.substring(start, start + length);
        }

        @Override
        public void consume() {
            if (position == input.length()) {
                throw new IllegalStateException("cannot consume EOF");
            }
            position++;
        }

        @Override
        public int LA(int offset) {
            int index;
            switch (Integer.signum(offset)) {
                case -1:
                    index = position + offset;
                    return index < 0 ? IntStream.EOF : toUpperCase(input.charAt(index));
                case 0:
                    return 0;
                case 1:
                    index = position + offset - 1;
                    return index >= input.length() ? IntStream.EOF : toUpperCase(input.charAt(index));
                default:
                    throw new UnsupportedOperationException("Not reached");
            }
        }

        @Override
        public int mark() {
            return -1;
        }

        @Override
        public void release(int marker) {
        }

        @Override
        public int index() {
            return position;
        }

        @Override
        public void seek(int index) {
            position = index;
        }

        @Override
        public int size() {
            return input.length();
        }

        @Override
        public String getSourceName() {
            return IntStream.UNKNOWN_SOURCE_NAME;
        }
    }
}
