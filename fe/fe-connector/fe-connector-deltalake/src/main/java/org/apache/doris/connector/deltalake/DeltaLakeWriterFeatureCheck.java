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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.DorisConnectorException;

import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.StructField;

import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

/** Reject tables whose writer requirements the Delta Lake connector cannot satisfy. */
final class DeltaLakeWriterFeatureCheck {
    private static final Set<String> SUPPORTED_WRITER_FEATURES = Set.of(
            "columnMapping", "timestampNtz", "typeWidening", "typeWidening-preview", "v2Checkpoint",
            "deletionVectors", "changeDataFeed", "vacuumProtocolCheck", "appendOnly", "rowTracking",
            "inCommitTimestamp", "domainMetadata", "materializePartitionColumns", "clustering",
            "variantType", "variantType-preview", "variantShredding", "variantShredding-preview", "invariants",
            DeltaLakeColumnDefaults.FEATURE, "checkpointProtection", "icebergCompatV2", "icebergCompatV3",
            "icebergWriterCompatV1", "icebergWriterCompatV3", "collations", "collations-preview");

    private DeltaLakeWriterFeatureCheck() {
    }

    static String filesystemFeature(String requested) {
        // Kernel can fold an explicit writer feature into a legacy protocol with no writerFeatures list.
        return SUPPORTED_WRITER_FEATURES.stream().filter(requested::equalsIgnoreCase).findFirst()
                .orElseThrow(() -> new DorisConnectorException("Unsupported Delta Lake writer feature: " + requested));
    }

    static void check(String table, DeltaLakeCatalogType catalogType, int writerVersion,
            Set<String> writerFeatures, boolean hasCheckConstraints, Stream<StructField> fields) {
        if (writerVersion > 7) {
            throw new DorisConnectorException("Unsupported Delta Lake writer protocol version "
                    + writerVersion + " for table " + table);
        }
        Set<String> unsupported = new TreeSet<>(writerFeatures);
        unsupported.removeAll(SUPPORTED_WRITER_FEATURES);
        if (catalogType == DeltaLakeCatalogType.UC) {
            unsupported.remove("catalogManaged");
        }
        // Upgrading legacy protocols to writer version 7 makes even inactive legacy features explicit.
        // Check actual requirements in the schema and configuration below, including on legacy tables.
        unsupported.removeAll(Set.of("checkConstraints", "generatedColumns", "identityColumns"));
        if (hasCheckConstraints && (writerVersion < 3
                || writerVersion == 7 && !writerFeatures.contains("checkConstraints"))) {
            unsupported.add("checkConstraints");
        }
        fields.forEach(field -> {
            FieldMetadata metadata = field.getMetadata();
            if (metadata.contains(DeltaLakeWriteRules.INVARIANT)
                    && (writerVersion < 2 || writerVersion == 7 && !writerFeatures.contains("invariants"))) {
                unsupported.add("invariants (delta.invariants on column " + field.getName() + ")");
            }
            if (metadata.contains(DeltaLakeWriteRules.GENERATION)
                    && (writerVersion < 4 || writerVersion == 7 && !writerFeatures.contains("generatedColumns"))) {
                unsupported.add("generatedColumns");
            }
            if (metadata.getEntries().keySet().stream().anyMatch(key -> key.startsWith("delta.identity."))) {
                unsupported.add("identityColumns");
            }
        });
        if (!unsupported.isEmpty()) {
            throw new DorisConnectorException("Unsupported Delta Lake writer features " + unsupported
                    + " for table " + table);
        }
    }

    static void checkAppendOnly(String table, boolean appendOnly, boolean isOverwrite) {
        if (isOverwrite && appendOnly) {
            throw new DorisConnectorException("Cannot overwrite or remove data from Delta Lake table "
                    + table + " with delta.appendOnly=true");
        }
    }
}
