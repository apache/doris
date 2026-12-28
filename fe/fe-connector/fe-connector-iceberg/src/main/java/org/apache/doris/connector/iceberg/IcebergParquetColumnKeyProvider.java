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

import java.util.List;

/** Operator-installed interpretation of the producer's opaque Parquet column-key metadata. */
public interface IcebergParquetColumnKeyProvider extends AutoCloseable {
    byte[] keyFor(Request request, KeyUnwrapper kms);

    @Override
    default void close() {
    }

    interface KeyUnwrapper {
        byte[] unwrap(byte[] wrappedKey, String wrappingKeyId);
    }

    final class Request {
        private final String location;
        private final List<String> physicalPath;
        private final byte[] metadata;

        public Request(String location, List<String> physicalPath, byte[] metadata) {
            this.location = location;
            this.physicalPath = List.copyOf(physicalPath);
            this.metadata = metadata == null ? null : metadata.clone();
        }

        public String location() {
            return location;
        }

        public List<String> physicalPath() {
            return physicalPath;
        }

        public byte[] metadata() {
            return metadata == null ? null : metadata.clone();
        }

        @Override
        public String toString() {
            return "IcebergParquetColumnKeyProvider.Request(<redacted>)";
        }
    }
}
