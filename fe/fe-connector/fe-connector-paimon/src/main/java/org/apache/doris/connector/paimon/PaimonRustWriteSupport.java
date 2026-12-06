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

import org.apache.commons.lang3.StringUtils;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.TimestampType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** Selects the table features supported by the Rust writer and its Java commit protocol. */
public final class PaimonRustWriteSupport {
    private PaimonRustWriteSupport() {
    }

    public static boolean isSupported(FileStoreTable table, List<String> columns,
            Map<String, String> storageOptions) {
        return unsupportedReason(table, columns, storageOptions).isEmpty();
    }

    public static Optional<String> unsupportedReason(FileStoreTable table, List<String> columns,
            Map<String, String> storageOptions) {
        Map<String, String> options = table.options();
        CoreOptions coreOptions = new CoreOptions(options);
        if (!(table instanceof AppendOnlyFileStoreTable) && !(table instanceof PrimaryKeyFileStoreTable)) {
            return Optional.of("table_implementation");
        }
        if (PaimonTableDescriptor.usesRestDataToken(table)) {
            // A captured STS token can expire during an INSERT; only JNI preserves REST refresh.
            return Optional.of("rest_vended_credentials");
        }
        // Fixed and dynamic buckets reuse the existing Doris bucket routing or
        // single-writer distribution. Keep postpone bucket layout on JNI.
        if (coreOptions.bucket() != -1 && coreOptions.bucket() < 1) {
            return Optional.of("bucket_mode");
        }
        if (!"main".equals(CoreOptions.branch(options))) {
            return Optional.of("non_main_branch");
        }
        // Rust's cross-partition assigner rejects TTL-based index state.
        if (table.bucketMode() == BucketMode.KEY_DYNAMIC
                && options.containsKey("cross-partition-upsert.index-ttl")) {
            return Optional.of("cross_partition_index_ttl");
        }
        // The C writer emits level-0 files without compaction. First-row batch
        // scans skip those files, so a successful INSERT would remain invisible.
        if (coreOptions.mergeEngine() == CoreOptions.MergeEngine.FIRST_ROW) {
            return Optional.of("first_row_requires_compaction");
        }
        if (!"parquet".equalsIgnoreCase(coreOptions.formatType())) {
            return Optional.of("file_format");
        }
        if (!columns.equals(table.schema().fields().stream().map(DataField::name).collect(Collectors.toList()))) {
            return Optional.of("column_mapping");
        }
        for (Map.Entry<String, String> option : options.entrySet()) {
            String key = option.getKey();
            // External-path rolling differs from Java. Automatic compaction also
            // needs the Java writer; the FE committer only publishes Rust files.
            if (key.startsWith("file-index.") || key.startsWith("global-index.")
                    || key.startsWith("data-file.external-paths") || key.startsWith("compaction.")
                    || key.startsWith("num-sorted-run.") || key.equals("commit.force-compact")
                    || (key.startsWith("fields.") && key.endsWith(".ignore-delete"))
                    || key.startsWith("blob.") || key.startsWith("scan.snapshot")
                    || key.startsWith("scan.tag") || key.startsWith("scan.timestamp")
                    || key.startsWith("incremental-") || key.equals("rowkind.field")
                    || (key.equals("changelog-producer") && !option.getValue().equals("none"))
                    || ((key.equals("data-evolution.enabled") || key.equals("row-tracking.enabled")
                            || key.equals("deletion-vectors.enabled"))
                            && Boolean.parseBoolean(option.getValue()))
                    || (key.equals("type") && !option.getValue().equals("paimon"))) {
                return Optional.of("table_option:" + key);
            }
        }
        for (DataField field : table.schema().fields()) {
            // Java replaces nullable input with schema defaults. The Rust file-store
            // writer does not implement this behavior yet, including explicit NULLs.
            if (field.defaultValue() != null) {
                return Optional.of("schema_defaults");
            }
            switch (field.type().getTypeRoot()) {
                case BOOLEAN:
                case TINYINT:
                case SMALLINT:
                case INTEGER:
                case BIGINT:
                case FLOAT:
                case DOUBLE:
                case CHAR:
                case VARCHAR:
                case BINARY:
                case VARBINARY:
                case DECIMAL:
                case DATE:
                    break;
                case TIMESTAMP_WITHOUT_TIME_ZONE:
                    if (((TimestampType) field.type()).getPrecision() > 6) {
                        return Optional.of("timestamp_precision");
                    }
                    break;
                default:
                    return Optional.of("column_type:" + field.type().getTypeRoot().name());
            }
        }
        String scheme = table.location().toUri().getScheme();
        if (scheme == null || scheme.equals("file")) {
            return Optional.empty();
        }
        if (!scheme.equals("s3")) {
            return Optional.of("unsupported_filesystem");
        }
        Map<String, String> normalized = PaimonTableDescriptor.normalizeStorage(
                table.location().toString(), storageOptions);
        // Refreshable credentials and ambient SDK provider chains require separate integration.
        boolean supported = !normalized.containsKey("AWS_ROLE_ARN")
                && !normalized.containsKey("s3.assumed.role.arn")
                && !normalized.containsKey("fs.s3a.assumed.role.arn")
                && StringUtils.isNotBlank(normalized.get("s3.access-key"))
                && StringUtils.isNotBlank(normalized.get("s3.secret-key"))
                && StringUtils.isNotBlank(normalized.get("s3.region"));
        return supported ? Optional.empty() : Optional.of("s3_credentials_or_region");
    }
}
