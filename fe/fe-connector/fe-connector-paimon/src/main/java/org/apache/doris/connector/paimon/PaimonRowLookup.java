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

import org.apache.doris.connector.spi.scan.ConnectorScanRange;

import org.apache.paimon.table.source.RawFile;

import java.util.List;
import java.util.Optional;

/** How the selected reader can locate a ranked row. Ordinary scan support alone is insufficient. */
enum PaimonRowLookup {
    NONE,
    FILE_POSITION;

    static PaimonRowLookup forSplit(PaimonReaderSelector.Reader reader, Optional<List<RawFile>> files) {
        if (reader != PaimonReaderSelector.Reader.NATIVE) {
            // Neither SDK reader currently returns a location usable for second-phase fetch.
            return NONE;
        }
        // Native selection guarantees a nonempty set of raw files.
        return files.orElseThrow().stream().allMatch(file -> supportsFilePosition(
                PaimonScanUtils.getFileFormatBySuffix(file.path()).orElseThrow())) ? FILE_POSITION : NONE;
    }

    static PaimonRowLookup forRange(ConnectorScanRange range) {
        return range.isNativeReadRange() && supportsFilePosition(range.getFileFormat()) ? FILE_POSITION : NONE;
    }

    private static boolean supportsFilePosition(String format) {
        return "parquet".equalsIgnoreCase(format) || "orc".equalsIgnoreCase(format);
    }
}
