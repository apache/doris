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

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DeleteFile;

import java.util.IdentityHashMap;
import java.util.Map;

/** Bounds one encrypted task or the keys retained by an eager scan before queue backpressure. */
final class IcebergEncryptionPlanBudget {
    static final long MAX_RETAINED_BYTES = 64L << 20;
    private final long limit;
    private long retained;
    private boolean encrypted;
    private Map<IcebergFileEncryption, Boolean> retainedKeys;

    IcebergEncryptionPlanBudget(long limit, boolean encrypted) {
        if (limit <= 0 || limit == Long.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid encryption planning budget");
        }
        this.limit = limit;
        this.encrypted = encrypted;
    }

    static long carrierBytes(ContentFile<?> file) {
        long bytes = 256L + 2L * file.location().length();
        if (file instanceof DeleteFile && ((DeleteFile) file).equalityFieldIds() != null) {
            bytes += 16L * ((DeleteFile) file).equalityFieldIds().size();
        }
        return bytes;
    }

    void addCarrier(ContentFile<?> file) {
        add(carrierBytes(file));
    }

    void addEncryption(IcebergFileEncryption key) {
        if (key != null) {
            encrypted = true;
            add(key.cacheWeight());
        }
    }

    void addRetainedEncryption(IcebergFileEncryption key) {
        // Slices share an immutable carrier, but eviction/reload can produce another owned copy
        // with identical bytes. Charge each retained object once, never just each key value/path.
        if (key == null) {
            return;
        }
        if (retainedKeys == null) {
            retainedKeys = new IdentityHashMap<>();
        }
        if (retainedKeys.put(key, Boolean.TRUE) == null) {
            addEncryption(key);
        }
    }

    private void add(long bytes) {
        // Keep accounting before the first encrypted delete without restricting existing plaintext tasks.
        retained = bytes > limit - retained ? limit + 1 : retained + bytes;
        if (encrypted && retained > limit) {
            String reason = retainedKeys == null
                    ? "key material and delete descriptors exceed the per-task planning budget"
                    : "retained key material exceeds the eager scan planning budget";
            throw new IllegalArgumentException("Iceberg encryption [ENCRYPTION_PLAN_TOO_LARGE]: " + reason);
        }
    }
}
