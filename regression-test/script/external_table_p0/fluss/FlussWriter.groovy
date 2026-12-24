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

import org.apache.fluss.client.ConnectionFactory
import org.apache.fluss.client.admin.OffsetSpec
import org.apache.fluss.config.Configuration
import org.apache.fluss.exception.FlussRuntimeException
import org.apache.fluss.exception.InvalidMetadataException
import org.apache.fluss.exception.LakeTableSnapshotNotExistException
import org.apache.fluss.exception.PartitionNotExistException
import org.apache.fluss.exception.TableAlreadyExistException
import org.apache.fluss.metadata.PartitionSpec
import org.apache.fluss.metadata.Schema
import org.apache.fluss.metadata.TableBucket
import org.apache.fluss.metadata.TableChange
import org.apache.fluss.metadata.TableDescriptor
import org.apache.fluss.metadata.TablePath
import org.apache.fluss.row.BinaryString
import org.apache.fluss.row.GenericRow
import org.apache.fluss.types.DataTypes

import java.util.concurrent.CompletionException
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit

// Keep mutable tables out of fluss_test: the frozen fixture verifies its exact table list.
class FlussWriter implements Closeable {
    final def connection
    final def admin

    private final String prefix
    private final Set<TablePath> created = []

    FlussWriter(String servers, String prefix) {
        this.prefix = prefix
        def config = Configuration.fromMap(["bootstrap.servers": servers])
        connection = ConnectionFactory.createConnection(config)
        // The caller cannot close a partially constructed fixture. Bootstrap already owns I/O threads.
        try {
            admin = connection.getAdmin()
        } catch (Throwable failure) {
            try {
                connection.close()
            } catch (Throwable cleanup) {
                failure.addSuppressed(cleanup)
            }
            throw failure
        }
    }

    def create(String name, boolean keyed, boolean partitioned = false, Map options = [:]) {
        def path = TablePath.of("fluss", prefix + "_" + name)
        if (created.contains(path)) {
            admin.dropTable(path, false).get()
        }
        def schema = Schema.newBuilder().column("id", DataTypes.INT().copy(false))
                .column("amount", DataTypes.INT())
        def table = TableDescriptor.builder().properties(options)
        if (partitioned) {
            schema.column("dt", DataTypes.STRING().copy(false))
            table.partitionedBy("dt")
        }
        if (keyed) {
            schema.primaryKey("id")
        }
        table.distributedBy(1, "id")
        // A lost CREATE response can leave a committed table behind. The suite owns its UUID
        // namespace unless the server explicitly reports that the name was already taken.
        created.add(path)
        try {
            admin.createTable(path, table.schema(schema.build()).build(), false).get()
        } catch (ExecutionException e) {
            if (e.cause instanceof TableAlreadyExistException) {
                created.remove(path)
            }
            throw e
        }
        return path
    }

    void write(path, Iterable rows, boolean delete = false) {
        // Reuse the bootstrapped connection. A failed SDK bootstrap can leave unowned RPC threads.
        connection.getTable(path).withCloseable { table ->
            def keyed = table.getTableInfo().hasPrimaryKey()
            def writer = keyed ? table.newUpsert().createWriter() : table.newAppend().createWriter()
            def writes = rows.collect { fields ->
                def values = fields.collect { it instanceof String ? BinaryString.fromString(it) : it }
                def row = GenericRow.of(*values)
                if (delete) {
                    return writer.delete(row)
                }
                return keyed ? writer.upsert(row) : writer.append(row)
            }
            // flush() can return even when a per-record future completed exceptionally.
            writer.flush()
            writes.each { it.get() }
        }
    }

    long earliest(path) {
        return admin.listOffsets(path, [0], new OffsetSpec.EarliestSpec()).all().get().get(0)
    }

    long latest(path) {
        return admin.listOffsets(path, [0], new OffsetSpec.LatestSpec()).all().get().get(0)
    }

    long readableOffset(path) {
        def bucket = new TableBucket(admin.getTableInfo(path).get().tableId, 0)
        try {
            def offsets = admin.getReadableLakeSnapshot(path).get().tableBucketsOffset
            return offsets.getOrDefault(bucket, -1L)
        } catch (ExecutionException e) {
            if (e.cause instanceof LakeTableSnapshotNotExistException) {
                return -1L
            }
            throw e
        }
    }

    void writeRange(path, int start, int end) {
        connection.getTable(path).withCloseable { table ->
            def writer = table.newUpsert().createWriter()
            for (int id = start; id < end;) {
                def writes = []
                while (id < end && writes.size() < 4096) {
                    writes.add(writer.upsert(GenericRow.of(id, id)))
                    id++
                }
                writer.flush()
                writes.each { it.get() }
            }
        }
    }

    void addColumn(path) {
        admin.alterTable(path, [TableChange.addColumn("extra", DataTypes.INT(), null,
                TableChange.ColumnPosition.last())], false).get()
    }

    void partition(path, String value, boolean drop = false) {
        def spec = new PartitionSpec([dt: value])
        if (drop) {
            admin.dropPartition(path, spec, false).get()
        } else {
            admin.createPartition(path, spec, false).get()
        }
    }

    boolean emptyPartitionReady(path, String name, int buckets, Long previousId) {
        // CREATE returns before tablet metadata is published. Refresh routing for every bucket
        // and reject the previous incarnation even when its name is still visible.
        try {
            def partition = admin.listPartitionInfos(path).get(10, TimeUnit.SECONDS).find {
                it.partitionName == name
            }
            if (partition == null || partition.partitionId == previousId || partition.bucketCount != buckets) {
                return false
            }
            def offsets = admin.listOffsets(path, name, (0..<buckets).toList(), new OffsetSpec.LatestSpec())
                    .all().get(10, TimeUnit.SECONDS)
            return offsets.size() == buckets && offsets.values().every { it == 0L }
        } catch (Exception e) {
            def cause = e
            while ((cause instanceof ExecutionException || cause instanceof CompletionException) && cause.cause) {
                cause = cause.cause
            }
            // Fluss 1.0 reports an unassigned leader as a generic runtime exception.
            if (cause instanceof PartitionNotExistException || cause instanceof InvalidMetadataException ||
                    (cause instanceof FlussRuntimeException && cause.message?.startsWith("Leader not found after retry"))) {
                return false
            }
            throw e
        }
    }

    void rescale(path, int buckets) {
        admin.alterTable(path, [TableChange.modifyBucketCount(buckets)], false).get()
    }

    void setRetention(path, String ttl) {
        admin.alterTable(path, [TableChange.set("table.log.ttl", ttl)], false).get()
    }

    void close() {
        try {
            // Issue every drop before waiting so a failed drop cannot skip another table.
            def drops = created.collect { path -> admin.dropTable(path, true) }
            java.util.concurrent.CompletableFuture.allOf(*drops).get()
        } finally {
            try {
                admin.close()
            } finally {
                connection.close()
            }
        }
    }
}
