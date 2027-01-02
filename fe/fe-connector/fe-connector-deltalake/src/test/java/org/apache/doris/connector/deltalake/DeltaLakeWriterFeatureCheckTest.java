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

import io.delta.kernel.internal.actions.Format;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

class DeltaLakeWriterFeatureCheckTest {
    private static final StructType NOT_NULL = new StructType().add("id", IntegerType.INTEGER, false);

    @Test
    void acceptsSupportedWriterFeaturesAndOrdinaryNotNullColumns() {
        Set<String> writerFeatures = Set.of("columnMapping", "timestampNtz", "typeWidening", "typeWidening-preview",
                "v2Checkpoint", "deletionVectors", "changeDataFeed", "vacuumProtocolCheck", "appendOnly",
                "rowTracking", "inCommitTimestamp", "domainMetadata", "materializePartitionColumns", "clustering",
                "variantType", "variantType-preview", "variantShredding", "variantShredding-preview", "invariants",
                "allowColumnDefaults", "generatedColumns", "checkConstraints", "identityColumns",
                "checkpointProtection", "icebergCompatV2", "icebergCompatV3", "icebergWriterCompatV1",
                "icebergWriterCompatV3", "collations", "collations-preview");
        Metadata metadata = metadata(NOT_NULL, Map.of());
        DeltaKernelCompat.checkWriterFeatures(protocol(writerFeatures), metadata, DeltaLakeCatalogType.FILESYSTEM);
        // Older protocols implicitly support features such as generated columns without actually using them.
        DeltaKernelCompat.checkWriterFeatures(new Protocol(2, 6), metadata, DeltaLakeCatalogType.GLUE);
    }

    @Test
    void acceptsCatalogManagedOnlyOnUnityCatalog() {
        Protocol managed = protocol(Set.of("catalogManaged"));
        Metadata metadata = metadata(NOT_NULL, Map.of());
        DeltaKernelCompat.checkWriterFeatures(managed, metadata, DeltaLakeCatalogType.UC);
        for (DeltaLakeCatalogType catalog : List.of(DeltaLakeCatalogType.FILESYSTEM, DeltaLakeCatalogType.GLUE)) {
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaKernelCompat.checkWriterFeatures(managed, metadata, catalog));
            Assertions.assertTrue(error.getMessage().contains("catalogManaged"));
        }
    }

    @Test
    void rejectsAllUnsupportedAndUnknownWriterFeaturesByName() {
        Set<String> unsupported = Set.of("geospatial", "futureWriterFeature");
        Metadata metadata = metadata(NOT_NULL, Map.of());
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaKernelCompat.checkWriterFeatures(protocol(unsupported), metadata, DeltaLakeCatalogType.UC));
        Assertions.assertTrue(error.getMessage().contains(metadata.getId()));
        Assertions.assertTrue(error.getMessage().contains(new TreeSet<>(unsupported).toString()));
    }

    @Test
    void requiresWriterSupportForCollatedLeavesAndRejectsUnenforceableExpressions() {
        StructType schema = NOT_NULL.add("labels", new ArrayType(new MapType(StringType.STRING,
                new StringType("ICU.DE_DE"), true), true));
        var metadata = metadata(schema, Map.of());
        for (String feature : List.of("collations", "collations-preview")) {
            DeltaKernelCompat.checkWriterFeatures(protocol(Set.of(feature)), metadata, DeltaLakeCatalogType.FILESYSTEM);
            for (String key : List.of("delta.constraints.c", "Delta.Constraints.c")) {
                var checks = metadata(schema, Map.of(key, "id > 0"));
                var error = Assertions.assertThrows(DorisConnectorException.class, () ->
                        DeltaKernelCompat.checkWriterFeatures(protocol(Set.of(feature, "checkConstraints")),
                                checks, DeltaLakeCatalogType.GLUE));
                Assertions.assertTrue(error.getMessage().contains("non-binary collations"), error::getMessage);
            }
            Assertions.assertThrows(DorisConnectorException.class, () -> DeltaLakeCollations.checkWrite(
                    7, Set.of(feature), NOT_NULL.add("p", new StringType("SPARK.UTF8_LCASE")), Set.of("p"), false));
        }
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaKernelCompat.checkWriterFeatures(
                new Protocol(1, 2), metadata, DeltaLakeCatalogType.FILESYSTEM));
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaKernelCompat.checkWriterFeatures(
                protocol(Set.of("domainMetadata")), metadata, DeltaLakeCatalogType.FILESYSTEM));
    }

    @Test
    void rejectsFutureWriterProtocolWithNoKnownFeatures() {
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaKernelCompat.checkWriterFeatures(new Protocol(3, 8), metadata(NOT_NULL, Map.of()),
                        DeltaLakeCatalogType.UC));
        Assertions.assertTrue(error.getMessage().contains("writer protocol version 8"));
    }

    @Test
    void acceptsLegacyInvariantsOnlyOnSupportedFields() {
        FieldMetadata invariant = FieldMetadata.builder().putString("delta.invariants",
                "{\"expression\":{\"expression\":\"id > 0\"}}").build();
        StructType field = new StructType().add("id", IntegerType.INTEGER, true, invariant);
        var valid = metadata(field, Map.of());
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaKernelCompat.checkWriterFeatures(
                new Protocol(1, 1), valid, DeltaLakeCatalogType.FILESYSTEM));
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaKernelCompat.checkWriterFeatures(
                protocol(Set.of("checkConstraints")), valid, DeltaLakeCatalogType.FILESYSTEM));
        for (Protocol protocol : List.of(new Protocol(1, 2), protocol(Set.of("invariants")))) {
            DeltaKernelCompat.checkWriterFeatures(protocol, metadata(field, Map.of()), DeltaLakeCatalogType.FILESYSTEM);
            for (var nested : List.of(new StructType().add("s", field),
                    new StructType().add("a", new ArrayType(field, true)),
                    new StructType().add("m", new MapType(StringType.STRING, field, true)),
                    new StructType().add("am", new ArrayType(new MapType(StringType.STRING, field, true), true)))) {
                DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                        () -> DeltaKernelCompat.checkWriterFeatures(protocol, metadata(nested, Map.of()),
                                DeltaLakeCatalogType.FILESYSTEM));
                Assertions.assertTrue(error.getMessage().contains("delta.invariants on column id"));
            }
        }
    }

    @Test
    void rejectsMalformedMetadataBeforeExpressionBinding() {
        for (String value : List.of("not json", "{}", "null", "{\"expression\":{\"expression\":\" \"}}",
                "{\"expression\":{\"expression\":true}}", "{\"expression\":{\"expression\":\"id > 0\"}} {}")) {
            var field = FieldMetadata.builder().putString("delta.invariants", value).build();
            var schema = new StructType().add("id", IntegerType.INTEGER, true, field);
            var failure = Assertions.assertThrows(DorisConnectorException.class, () ->
                    DeltaKernelCompat.checkWriterFeatures(new Protocol(1, 2), metadata(schema, Map.of()),
                            DeltaLakeCatalogType.FILESYSTEM));
            Assertions.assertTrue(failure.getMessage().contains("Invalid delta.invariants"));
        }
        for (var properties : List.of(Map.of("delta.constraints.p", "id > 0", "Delta.Constraints.P", "id < 5"),
                Map.of("Delta.Constraints. ", "id > 0"), Map.of("delta.constraints.p", ""))) {
            Assertions.assertThrows(DorisConnectorException.class, () -> DeltaKernelCompat.checkWriterFeatures(
                    new Protocol(1, 3), metadata(NOT_NULL, properties), DeltaLakeCatalogType.FILESYSTEM));
        }
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaKernelCompat.checkWriterFeatures(
                new Protocol(1, 2), metadata(NOT_NULL, Map.of("Delta.Constraints.P", "id > 0")),
                DeltaLakeCatalogType.FILESYSTEM));
    }

    @Test
    void validatesLegacyAndExplicitColumnFeatureRequirements() {
        FieldMetadata generated = FieldMetadata.builder().putString("delta.generationExpression", "id + 1").build();
        FieldMetadata identity = FieldMetadata.builder().putLong("delta.identity.start", 1)
                .putLong("delta.identity.step", 1).putBoolean("delta.identity.allowExplicitInsert", false).build();
        StructType schema = NOT_NULL.add("incremented", IntegerType.INTEGER, generated)
                .add("sequence", IntegerType.INTEGER, identity);
        Metadata metadata = metadata(schema, Map.of("delta.constraints.positive", "id > 0"));
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaKernelCompat.checkWriterFeatures(new Protocol(2, 6), metadata,
                        DeltaLakeCatalogType.FILESYSTEM));
        DeltaKernelCompat.checkWriterFeatures(new Protocol(1, 3),
                metadata(NOT_NULL, Map.of("delta.constraints.positive", "id > 0")), DeltaLakeCatalogType.FILESYSTEM);
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaKernelCompat.checkWriterFeatures(
                protocol(Set.of("invariants")), metadata(NOT_NULL, Map.of("delta.constraints.positive", "id > 0")),
                DeltaLakeCatalogType.FILESYSTEM));
        StructType onlyGenerated = NOT_NULL.add("incremented", IntegerType.INTEGER, generated);
        DeltaKernelCompat.checkWriterFeatures(new Protocol(1, 4), metadata(onlyGenerated, Map.of()),
                DeltaLakeCatalogType.FILESYSTEM);
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaKernelCompat.checkWriterFeatures(
                protocol(Set.of("invariants")), metadata(onlyGenerated, Map.of()), DeltaLakeCatalogType.FILESYSTEM));
        Assertions.assertTrue(error.getMessage().contains("identityColumns"));
    }

    @Test
    void checkpointProtectionRequiresAValidBoundaryAndFeature() {
        var protectedTable = protocol(Set.of("checkpointProtection"));
        for (String invalid : List.of("-1", "1.5", "not-a-number")) {
            Assertions.assertThrows(DorisConnectorException.class, () -> DeltaKernelCompat.checkWriterFeatures(
                    protectedTable, metadata(NOT_NULL, Map.of(DeltaKernelCompat.PROTECTION_BOUNDARY, invalid)),
                    DeltaLakeCatalogType.FILESYSTEM));
        }
        var metadata = metadata(NOT_NULL, Map.of(DeltaKernelCompat.PROTECTION_BOUNDARY, "7"));
        DeltaKernelCompat.checkWriterFeatures(protectedTable, metadata, DeltaLakeCatalogType.FILESYSTEM);
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaKernelCompat.checkWriterFeatures(
                protocol(Set.of()), metadata, DeltaLakeCatalogType.FILESYSTEM));
    }

    @Test
    void appendOnlyAllowsInsertsAndRejectsOverwriteOnlyWhenEnabled() {
        Metadata metadata = metadata(NOT_NULL, Map.of("delta.appendOnly", "true"));
        DeltaKernelCompat.checkAppendOnly(metadata, false);
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaKernelCompat.checkAppendOnly(metadata, true));
        Assertions.assertTrue(error.getMessage().contains("delta.appendOnly=true"));
        DeltaKernelCompat.checkAppendOnly(metadata(NOT_NULL, Map.of()), true);
        DeltaKernelCompat.checkAppendOnly(metadata(NOT_NULL, Map.of("delta.appendOnly", "false")), true);
    }

    private static Protocol protocol(Set<String> writerFeatures) {
        return new Protocol(3, 7, Set.of(), writerFeatures);
    }

    private static Metadata metadata(StructType schema, Map<String, String> configuration) {
        return new Metadata("table-id", Optional.empty(), Optional.empty(), new Format(), schema.toJson(), schema,
                VectorUtils.buildArrayValue(List.of(), StringType.STRING), Optional.empty(),
                VectorUtils.stringStringMapValue(configuration));
    }
}
