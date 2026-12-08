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

package org.apache.doris.datasource.split;

import org.apache.doris.common.Config;
import org.apache.doris.thrift.TScanRangeLocations;

import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TIOStreamTransport;

import java.io.OutputStream;
import java.nio.ByteBuffer;

/** Binary wire size without buffering payloads or using diagnostic protocols that redact file keys. */
final class FileScanRangeSize {
    // Leave room for the RPC/result/status envelopes, including under the default framed-transport limit.
    static final long MAX_BATCH_BYTES = (8L << 20) - (64L << 10);
    static final long MAX_QUEUE_BYTES = 32L << 20;

    private FileScanRangeSize() {
    }

    static long bytes(TScanRangeLocations range) {
        Counter counter = new Counter();
        try {
            range.write(new TBinaryProtocol(new TIOStreamTransport(counter)) {
                @Override
                public void writeString(String value) throws TException {
                    // Reject an oversized string before UTF-8 encoding allocates another large array.
                    counter.check(4L + value.length());
                    long length = 0;
                    for (int index = 0; index < value.length(); index++) {
                        char character = value.charAt(index);
                        if (character < 0x80) {
                            length++;
                        } else if (character < 0x800) {
                            length += 2;
                        } else if (Character.isHighSurrogate(character) && index + 1 < value.length()
                                && Character.isLowSurrogate(value.charAt(index + 1))) {
                            length += 4;
                            index++;
                        } else if (Character.isSurrogate(character)) {
                            // JDK UTF-8 replaces a lone surrogate with one '?' byte, not three bytes.
                            length++;
                        } else {
                            length += 3;
                        }
                    }
                    counter.add(4 + length);
                }

                @Override
                public void writeBinary(ByteBuffer value) {
                    counter.add(4L + value.remaining());
                }
            });
        } catch (TException failure) {
            throw new IllegalArgumentException("File scan [INVALID_RANGE]: cannot size scan range", failure);
        }
        return Math.max(1, counter.bytes);
    }

    private static final class Counter extends OutputStream {
        // Snapshot once so a mutable configuration update cannot change admission mid-message.
        private final long limit = Config.external_scan_max_single_range_bytes;
        private long bytes;

        private Counter() {
            if (limit <= 0 || limit > Integer.MAX_VALUE - (64L << 10)) {
                throw new IllegalArgumentException("File scan [INVALID_RANGE_BUDGET]: "
                        + "external_scan_max_single_range_bytes is outside the supported range");
            }
        }

        private void check(long additional) {
            if (additional > limit - bytes) {
                throw new IllegalArgumentException("File scan [SCAN_RANGE_TOO_LARGE]: "
                        + "one split exceeds the supported RPC byte budget");
            }
        }

        private void add(long additional) {
            check(additional);
            bytes += additional;
        }

        @Override
        public void write(int value) {
            check(1);
            bytes++;
        }

        @Override
        public void write(byte[] value, int offset, int length) {
            check(length);
            bytes += length;
        }
    }
}
