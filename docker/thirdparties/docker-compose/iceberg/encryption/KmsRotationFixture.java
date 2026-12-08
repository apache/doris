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

import java.net.URI;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.encryption.BaseEncryptedKey;
import org.apache.iceberg.encryption.EncryptedKey;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.JsonUtil;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.kms.model.AlreadyExistsException;
import software.amazon.awssdk.services.kms.model.KmsException;

/** Quiescent mock master-key rotation with real KEK rewrap and explicit stale-wrap negative controls. */
public final class KmsRotationFixture {
    static final String DB = "iceberg_encryption_rotation_db";
    private static final String WAREHOUSE = "s3://iceberg-encryption/rotation";
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    private static final Map<String, List<OldWrap>> OLD_WRAPS = new ConcurrentHashMap<>();

    private KmsRotationFixture() {
    }

    private record OldWrap(String physicalKeyId, byte[] ciphertext) {
    }

    private static KmsClient client(String endpoint) {
        return KmsClient.builder().endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1)
                .credentialsProvider(new IcebergEncryptionFixture.FixtureCredentials())
                .overrideConfiguration(config -> config.apiCallTimeout(java.time.Duration.ofSeconds(15)))
                .build();
    }

    public static void reset(HiveCatalog catalog, S3FileIO cleanup, Map<String, String> properties) throws Exception {
        Namespace namespace = Namespace.of(DB);
        if (!catalog.namespaceExists(namespace)) {
            catalog.createNamespace(namespace, Map.of("location", "file:/tmp/" + DB));
        }
        try (KmsClient service = client(properties.get("kms.endpoint"));
                KeyManagementClient kms = EncryptionUtil.createKmsClient(properties)) {
            for (int version : new int[] {3, 4}) {
                String name = "rotated_v" + version;
                String alias = "alias/doris-pme-rotation-v" + version;
                List<String> physicalKeys = new ArrayList<>();
                for (int generation = 0; generation < 3; generation++) {
                    physicalKeys.add(service.createKey().keyMetadata().arn());
                }
                try {
                    service.createAlias(builder -> builder.aliasName(alias).targetKeyId(physicalKeys.get(0)));
                } catch (AlreadyExistsException existing) {
                    service.updateAlias(builder -> builder.aliasName(alias).targetKeyId(physicalKeys.get(0)));
                }
                TableIdentifier id = TableIdentifier.of(DB, name);
                catalog.dropTable(id, false);
                String location = WAREHOUSE + "/" + name;
                cleanup.deletePrefix(location + "/");
                Table table = catalog.buildTable(id, SCHEMA).withLocation(location).withProperties(Map.of(
                        TableProperties.FORMAT_VERSION, Integer.toString(version),
                        TableProperties.ENCRYPTION_TABLE_KEY, alias)).create();
                List<OldWrap> oldWraps = new ArrayList<>();
                for (int generation = 0; generation < 3; generation++) {
                    if (generation > 0) {
                        rewrap(table, kms, service, alias, physicalKeys.get(generation - 1),
                                physicalKeys.get(generation), oldWraps);
                        table.io().close();
                        table = catalog.loadTable(id);
                    }
                    DataFile data = EncryptedDvFixture.writeData(table, generation * 4 + 1,
                            generation * 4 + 4, true, false);
                    table.newFastAppend().appendFile(data).commit();
                    BaseDVFileWriter writer = new BaseDVFileWriter(OutputFileFactory.builderFor(table, 0, generation)
                            .format(FileFormat.PUFFIN).build(), path -> null);
                    try (BaseDVFileWriter closeable = writer) {
                        closeable.delete(data.location(), 1, table.spec(), data.partition());
                    }
                    org.apache.iceberg.RowDelta delta = table.newRowDelta();
                    writer.result().deleteFiles().forEach(delta::addDeletes);
                    delta.commit();
                    table.manageSnapshots().createTag("generation_" + (generation + 1),
                            table.currentSnapshot().snapshotId()).commit();
                }
                table.io().close();
                for (String old : physicalKeys.subList(0, 2)) {
                    // Moto's DisableKey requires the canonical UUID even though AWS also accepts an ARN.
                    String physicalId = service.describeKey(builder -> builder.keyId(old)).keyMetadata().keyId();
                    service.disableKey(builder -> builder.keyId(physicalId));
                }
                OLD_WRAPS.put(name, List.copyOf(oldWraps));
            }
        }
    }

    private static void rewrap(Table table, KeyManagementClient kms, KmsClient service, String alias,
            String previous, String next, List<OldWrap> oldWraps) {
        TableOperations operations = ((HasTableOperations) table).operations();
        TableMetadata base = operations.refresh();
        List<EncryptedKey> replacements = new ArrayList<>();
        for (EncryptedKey key : base.encryptionKeys()) {
            if (!alias.equals(key.encryptedById())) {
                continue;
            }
            byte[] plaintext = ByteBuffers.toByteArray(kms.unwrapKey(key.encryptedKeyMetadata(), previous));
            try {
                // A preparation failure must leave both the current metadata and alias unchanged.
                boolean rejected = false;
                try {
                    kms.wrapKey(ByteBuffer.wrap(plaintext), "alias/missing-pme-rotation-fixture");
                } catch (KmsException expected) {
                    rejected = true;
                }
                require(rejected, "Missing wrapping key must reject preparation");
                require(base.metadataFileLocation().equals(operations.refresh().metadataFileLocation()),
                        "Failed preparation changed table metadata");
                require(service.describeKey(builder -> builder.keyId(alias)).keyMetadata().arn().equals(previous),
                        "Failed preparation changed the alias");
                ByteBuffer wrapped = kms.wrapKey(ByteBuffer.wrap(plaintext), next);
                byte[] restored = ByteBuffers.toByteArray(kms.unwrapKey(wrapped.duplicate(), next));
                try {
                    require(MessageDigest.isEqual(plaintext, restored), "Prepared rewrap differs");
                } finally {
                    java.util.Arrays.fill(restored, (byte) 0);
                }
                replacements.add(new BaseEncryptedKey(key.keyId(), wrapped, alias, key.properties()));
                oldWraps.add(new OldWrap(previous, ByteBuffers.toByteArray(key.encryptedKeyMetadata())));
            } finally {
                java.util.Arrays.fill(plaintext, (byte) 0);
            }
        }
        require(!replacements.isEmpty(), "No root KEK was rewrapped");
        TableMetadata replacement = replaceKeys(base, replacements);
        TableMetadata concurrent = TableMetadata.buildFrom(base).setProperties(
                Map.of("fixture.rotation.cas-probe", java.util.UUID.randomUUID().toString())).build();
        operations.commit(base, concurrent);
        String beforeFailedCas = operations.current().metadataFileLocation();
        boolean staleRejected = false;
        try {
            commitWithAlias(operations, base, replacement, service, alias, previous, next);
        } catch (CommitFailedException expected) {
            staleRejected = true;
        }
        require(staleRejected && beforeFailedCas.equals(operations.refresh().metadataFileLocation()),
                "Stale CAS changed table metadata");
        require(service.describeKey(request -> request.keyId(alias)).keyMetadata().arn().equals(previous),
                "Failed CAS did not restore the alias");
        TableMetadata refreshed = operations.refresh();
        commitWithAlias(operations, refreshed, replaceKeys(refreshed, replacements), service, alias, previous, next);
    }

    private static TableMetadata replaceKeys(TableMetadata base, List<EncryptedKey> replacements) {
        TableMetadata.Builder builder = TableMetadata.buildFrom(base);
        for (EncryptedKey key : replacements) {
            // addEncryptionKey alone ignores an existing ID; preserve child-key IDs and properties.
            builder.removeEncryptionKey(key.keyId()).addEncryptionKey(key);
        }
        return builder.build();
    }

    private static void commitWithAlias(TableOperations operations, TableMetadata base, TableMetadata replacement,
            KmsClient service, String alias, String previous, String next) {
        // Alias movement and catalog CAS cannot be atomic. This fixture is quiescent maintenance,
        // with rollback on CAS failure; it does not assert zero-downtime production rotation.
        service.updateAlias(request -> request.aliasName(alias).targetKeyId(next));
        try {
            operations.commit(base, replacement);
        } catch (RuntimeException failure) {
            service.updateAlias(request -> request.aliasName(alias).targetKeyId(previous));
            throw failure;
        }
    }

    public static String verify(HiveCatalog catalog, String strictEndpoint) throws java.io.IOException {
        try (KmsClient strict = client(strictEndpoint)) {
            return JsonUtil.generate(json -> {
                json.writeStartObject();
                json.writeArrayFieldStart("tables");
                for (int version : new int[] {3, 4}) {
                    String name = "rotated_v" + version;
                    List<OldWrap> wraps = OLD_WRAPS.get(name);
                    require(wraps != null && wraps.size() >= 2, "Rotation preparation has not run");
                    for (OldWrap old : wraps) {
                        boolean denied = false;
                        try {
                            strict.decrypt(request -> request.keyId(old.physicalKeyId())
                                    .ciphertextBlob(SdkBytes.fromByteArray(old.ciphertext())));
                        } catch (KmsException expected) {
                            denied = expected.awsErrorDetails().errorCode().equals("DisabledException");
                        }
                        require(denied, "Disabled old wrapping key must fail the direct-decrypt negative control");
                    }
                    Table table = catalog.loadTable(TableIdentifier.of(DB, name));
                    try (org.apache.iceberg.io.FileIO ignored = table.io()) {
                        json.writeStartObject();
                        json.writeStringField("name", name);
                        json.writeArrayFieldStart("history");
                        int index = 0;
                        for (Snapshot snapshot : table.snapshots()) {
                            List<Integer> rows = EncryptedDvFixture.read(table, snapshot.snapshotId());
                            int count = (index / 2) * 3 + (index % 2 == 0 ? 4 : 3);
                            require(rows.size() == count, "Rotated historical rows differ");
                            json.writeStartObject();
                            json.writeNumberField("snapshotId", snapshot.snapshotId());
                            json.writeArrayFieldStart("rows");
                            for (int value : rows) {
                                json.writeNumber(value);
                            }
                            json.writeEndArray();
                            json.writeEndObject();
                            index++;
                        }
                        require(index == 6, "Expected three encrypted data/delete generations");
                        json.writeEndArray();
                        json.writeEndObject();
                    }
                }
                json.writeEndArray();
                json.writeBooleanField("oldKeyNegativeControls", true);
                json.writeBooleanField("failedPreparationUnchanged", true);
                json.writeBooleanField("staleCasRolledBack", true);
                json.writeNumberField("generations", 3);
                json.writeEndObject();
            }, false);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
