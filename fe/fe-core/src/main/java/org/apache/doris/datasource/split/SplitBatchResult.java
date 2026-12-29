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

import org.apache.doris.thrift.TFetchSplitBatchResult;

import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TProtocol;

import java.nio.charset.StandardCharsets;

/** Preserve the binary RPC layout while bounding temporary UTF-8 storage for a large singleton split. */
public final class SplitBatchResult extends TFetchSplitBatchResult {
    private static final int CHUNK_CHARS = 8192;

    @Override
    public void write(TProtocol protocol) throws TException {
        // Only replace the standard binary writer. Custom protocols may redact credentials or
        // use a different wire encoding. The receiver's configured limit remains authoritative.
        if (protocol.getClass() != TBinaryProtocol.class) {
            super.write(protocol);
            return;
        }
        super.write(new TBinaryProtocol(protocol.getTransport()) {
            @Override
            public void writeString(String value) throws TException {
                if (value.length() <= CHUNK_CHARS) {
                    super.writeString(value);
                    return;
                }
                // A string has a single byte length on the wire. Never split a surrogate pair
                // across encodings, or each half would become a replacement character.
                writeI32(Math.toIntExact(FileScanRangeSize.utf8Length(value)));
                for (int start = 0; start < value.length();) {
                    int end = start + Math.min(CHUNK_CHARS, value.length() - start);
                    if (end < value.length() && Character.isHighSurrogate(value.charAt(end - 1))
                            && Character.isLowSurrogate(value.charAt(end))) {
                        end--;
                    }
                    byte[] bytes = value.substring(start, end).getBytes(StandardCharsets.UTF_8);
                    getTransport().write(bytes, 0, bytes.length);
                    start = end;
                }
            }
        });
    }
}
