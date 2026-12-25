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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.ConnectorContext;

import org.apache.paimon.table.source.DataSplit;

/** Per-scan policy for ordinary data splits. Each split can have different reader capabilities. */
final class PaimonReaderSelector {
    enum Reader {
        NATIVE, RUST, JNI
    }

    private final PaimonRustReaderSelector rust;
    private final boolean audit;
    private final boolean testRustReader;

    PaimonReaderSelector(ConnectorContext context, PaimonRustReaderSelector rust,
            boolean audit, boolean aggregatePushdown) {
        this.rust = rust;
        this.audit = audit;
        // Scope Rust reader regression coverage to the fixture catalog. Footer aggregates stay native.
        this.testRustReader = rust != null && !aggregatePushdown && context != null
                && context.isDebugPointEnabled("PaimonScan.testRustReader." + context.getCatalogName());
    }

    Reader select(DataSplit split, boolean nativeEligible) {
        return select(split, split, nativeEligible);
    }

    Reader select(DataSplit planned, DataSplit split, boolean nativeEligible) {
        if (nativeEligible && !testRustReader) {
            return Reader.NATIVE;
        }
        if (rust != null && (audit ? rust.canReadAudit(split) : rust.canRead(planned, split))) {
            return Reader.RUST;
        }
        return nativeEligible ? Reader.NATIVE : Reader.JNI;
    }
}
