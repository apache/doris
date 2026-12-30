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

package org.apache.iceberg.parquet;

import org.apache.iceberg.encryption.NativeEncryptionInputFile;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.util.ByteBuffers;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.parquet.hadoop.ParquetFileReader;

import java.io.IOException;
import java.util.Map;

/** Bridge to the SDK's InputFile adapter without depending on a Hadoop filesystem. */
public final class ManifestMetadataAccess {
    private ManifestMetadataAccess() {
    }

    /** Read authenticated native Parquet metadata while retaining the SDK file-key descriptor. */
    public static Map<String, String> read(InputFile file) throws IOException {
        ParquetReadOptions.Builder options = ParquetReadOptions.builder();
        if (file instanceof NativeEncryptionInputFile) {
            NativeEncryptionInputFile encrypted = (NativeEncryptionInputFile) file;
            NativeEncryptionKeyMetadata key = encrypted.keyMetadata();
            // The SDK's native wrapper describes Parquet modules; its generic stream is AGS1-only.
            // Match Parquet.read's native-key handling instead of opening that stream as plaintext.
            options.withDecryption(FileDecryptionProperties.builder()
                    .withFooterKey(ByteBuffers.toByteArray(key.encryptionKey()))
                    .withAADPrefix(ByteBuffers.toByteArray(key.aadPrefix())).build());
            file = encrypted.encryptedInputFile();
        }
        try (ParquetFileReader reader = ParquetFileReader.open(ParquetIO.file(file), options.build())) {
            return reader.getFooter().getFileMetaData().getKeyValueMetaData();
        }
    }
}
