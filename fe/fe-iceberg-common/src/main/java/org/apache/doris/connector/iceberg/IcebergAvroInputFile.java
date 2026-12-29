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

package org.apache.doris.connector.iceberg;

import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;

import java.io.IOException;

// Avro opens the stream before getLength() and before registering its reader. If a cancellation
// check throws in that gap, the caller still owns the stream via this group.
public final class IcebergAvroInputFile extends CloseableGroup implements InputFile {
    private final InputFile input;

    public IcebergAvroInputFile(InputFile input) {
        this.input = input;
    }

    @Override
    public long getLength() {
        return input.getLength();
    }

    @Override
    public String location() {
        return input.location();
    }

    @Override
    public boolean exists() {
        return input.exists();
    }

    @Override
    public SeekableInputStream newStream() {
        SeekableInputStream stream = input.newStream();
        SeekableInputStream owned = new SeekableInputStream() {
            private boolean closed;

            @Override
            public long getPos() throws IOException {
                return stream.getPos();
            }

            @Override
            public void seek(long position) throws IOException {
                stream.seek(position);
            }

            @Override
            public int read() throws IOException {
                return stream.read();
            }

            @Override
            public int read(byte[] bytes, int offset, int length) throws IOException {
                return stream.read(bytes, offset, length);
            }

            @Override
            public void close() throws IOException {
                if (!closed) {
                    closed = true;
                    stream.close();
                }
            }
        };
        addCloseable(owned);
        return owned;
    }
}
