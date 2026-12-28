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

package org.apache.doris.connector.iceberg.fixtures;

import org.apache.doris.connector.iceberg.IcebergParquetColumnKeyProvider;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** Installed only in the disposable regression cluster; understands the fixture producer's envelope. */
public final class FixtureColumnKeyProvider implements IcebergParquetColumnKeyProvider {
    @Override
    public byte[] keyFor(Request request, KeyUnwrapper kms) {
        byte[] metadata = request.metadata();
        if (metadata == null || metadata.length < 9 || metadata.length > 65536) {
            throw new IllegalArgumentException("Invalid fixture column-key metadata");
        }
        ByteBuffer bytes = ByteBuffer.wrap(metadata);
        if (bytes.getInt() != 0x504d4531) {
            throw new IllegalArgumentException("Unknown fixture column-key envelope");
        }
        int length = bytes.getInt();
        if (length <= 0 || length > 4096 || length >= bytes.remaining()) {
            throw new IllegalArgumentException("Invalid fixture wrapping-key identifier");
        }
        byte[] id = new byte[length];
        bytes.get(id);
        byte[] wrapped = new byte[bytes.remaining()];
        bytes.get(wrapped);
        return kms.unwrap(wrapped, new String(id, StandardCharsets.UTF_8));
    }
}
