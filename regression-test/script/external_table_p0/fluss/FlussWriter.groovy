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
import org.apache.fluss.config.ConfigOptions
import org.apache.fluss.config.Configuration
import org.apache.fluss.exception.FlussRuntimeException
import org.apache.fluss.exception.InvalidMetadataException
import org.apache.fluss.exception.LakeTableSnapshotNotExistException
import org.apache.fluss.exception.PartitionNotExistException
import org.apache.fluss.exception.TableAlreadyExistException
import org.apache.fluss.metadata.AggFunctions
import org.apache.fluss.metadata.MergeEngineType
import org.apache.fluss.metadata.PartitionSpec
import org.apache.fluss.metadata.Schema
import org.apache.fluss.metadata.TableBucket
import org.apache.fluss.metadata.TableChange
import org.apache.fluss.metadata.TableDescriptor
import org.apache.fluss.metadata.TablePath
import org.apache.fluss.row.BinaryString
import org.apache.fluss.row.GenericArray
import org.apache.fluss.row.GenericRow
import org.apache.fluss.row.TimestampLtz
import org.apache.fluss.row.TimestampNtz
import org.apache.fluss.types.DataTypes

import java.time.Duration
import java.util.concurrent.CompletableFuture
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
        def config = Configuration.fromMap(["bootstrap.servers": servers,
                                            "client.writer.buffer.wait-timeout": "15s",
                                            "client.writer.batch-timeout": "20ms"])
        connection = ConnectionFactory.createConnection(config)
        // The caller cannot close a partially constructed fixture. Bootstrap already owns I/O threads.
        try {
            admin = connection.getAdmin()
        } catch (Throwable failure) {
            try {
                connection.close(Duration.ofSeconds(10))
            } catch (Throwable cleanup) {
                failure.addSuppressed(cleanup)
            }
            throw failure
        }
    }

    def create(String name, boolean keyed, boolean partitioned = false, Map options = [:],
               int buckets = 1, String engine = null) {
        def path = TablePath.of("fluss", prefix + "_" + name)
        if (created.contains(path)) {
            admin.dropTable(path, false).get(30, TimeUnit.SECONDS)
        }
        def schema = Schema.newBuilder().column("id", DataTypes.INT().copy(false))
        def table = TableDescriptor.builder().properties(options)
        if (engine) {
            table.property(ConfigOptions.TABLE_MERGE_ENGINE, MergeEngineType.valueOf(engine))
        }
        if (engine == "VERSIONED") {
            table.property(ConfigOptions.TABLE_MERGE_ENGINE_VERSION_COLUMN, "amount")
        }
        if (engine == "AGGREGATION") {
            schema.column("amount", DataTypes.INT(), AggFunctions.SUM())
        } else {
            schema.column("amount", DataTypes.INT())
        }
        if (partitioned) {
            schema.column("dt", DataTypes.STRING().copy(false))
            table.partitionedBy("dt")
        }
        if (keyed) {
            schema.primaryKey(*(partitioned ? ["dt", "id"] : ["id"]))
        }
        table.distributedBy(buckets, "id")
        // A lost CREATE response can leave a committed table behind. The suite owns its UUID
        // namespace unless the server explicitly reports that the name was already taken.
        created.add(path)
        try {
            admin.createTable(path, table.schema(schema.build()).build(), false).get(30, TimeUnit.SECONDS)
        } catch (ExecutionException e) {
            if (e.cause instanceof TableAlreadyExistException) {
                created.remove(path)
            }
            throw e
        }
        return path
    }

    void write(path, Iterable rows, boolean delete = false, List updates = []) {
        // Reuse the bootstrapped connection. A failed SDK bootstrap can leave unowned RPC threads.
        connection.getTable(path).withCloseable { table ->
            def keyed = table.getTableInfo().hasPrimaryKey()
            def write = keyed ? table.newUpsert() : table.newAppend()
            if (updates) {
                write = write.partialUpdate(*updates)
            }
            def writer = write.createWriter()
            def writes = rows.collect { fields ->
                def values = fields.collect { it instanceof String ? BinaryString.fromString(it) : it }
                def row = GenericRow.of(*values)
                if (delete) {
                    return writer.delete(row)
                }
                return keyed ? writer.upsert(row) : writer.append(row)
            }
            // Fluss flush() can wait forever for an unassigned leader. Auto-sent batches report
            // each record's result through its future, including failures after the first write.
            CompletableFuture.allOf(writes as CompletableFuture[]).get(60, TimeUnit.SECONDS)
        }
    }

    List lookup(path, Iterable keys) {
        connection.getTable(path).withCloseable { table ->
            def reader = table.newLookup().createLookuper()
            def futures = keys.collect { reader.lookup(GenericRow.of(it)) }
            futures.collectMany { future ->
                future.get(30, TimeUnit.SECONDS).rowList.collect { [it.getInt(0), it.getInt(1)] }
            }
        }
    }

    long snapshotOffset(path) {
        admin.getLatestKvSnapshots(path).get(10, TimeUnit.SECONDS).getLogOffset(0).orElse(-1L)
    }

    void addTemporalColumns(path) {
        def columns = [ts: DataTypes.TIMESTAMP(6), ltz: DataTypes.TIMESTAMP_LTZ(6),
                       items: DataTypes.ARRAY(DataTypes.INT())]
        admin.alterTable(path, columns.collect { name, type ->
            TableChange.addColumn(name, type, null, TableChange.ColumnPosition.last())
        }, false).get(30, TimeUnit.SECONDS)
    }

    void writeTemporal(path, int id, long micros) {
        write(path, [[id, id * 10, TimestampNtz.fromMicros(micros), TimestampLtz.fromEpochMicros(micros),
                      new GenericArray([id, null, -id] as Integer[])]])
    }

    long earliest(path) {
        return admin.listOffsets(path, [0], new OffsetSpec.EarliestSpec()).all().get(30, TimeUnit.SECONDS).get(0)
    }

    long latest(path) {
        return admin.listOffsets(path, [0], new OffsetSpec.LatestSpec()).all().get(30, TimeUnit.SECONDS).get(0)
    }

    long readableOffset(path) {
        def bucket = new TableBucket(admin.getTableInfo(path).get(30, TimeUnit.SECONDS).tableId, 0)
        try {
            def offsets = admin.getReadableLakeSnapshot(path).get(30, TimeUnit.SECONDS).tableBucketsOffset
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
                // Spreading 4096 arguments exceeds the JVM method-handle arity limit.
                CompletableFuture.allOf(writes as CompletableFuture[]).get(60, TimeUnit.SECONDS)
            }
        }
    }

    void addColumn(path) {
        admin.alterTable(path, [TableChange.addColumn("extra", DataTypes.INT(), null,
                TableChange.ColumnPosition.last())], false).get(30, TimeUnit.SECONDS)
    }

    void partition(path, String value, boolean drop = false) {
        def spec = new PartitionSpec([dt: value])
        if (drop) {
            admin.dropPartition(path, spec, false).get(30, TimeUnit.SECONDS)
        } else {
            admin.createPartition(path, spec, false).get(30, TimeUnit.SECONDS)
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
        admin.alterTable(path, [TableChange.modifyBucketCount(buckets)], false).get(30, TimeUnit.SECONDS)
    }

    void setRetention(path, String ttl) {
        admin.alterTable(path, [TableChange.set("table.log.ttl", ttl)], false).get(30, TimeUnit.SECONDS)
    }

    void close() {
        try {
            // Issue every drop before waiting so a failed drop cannot skip another table.
            def drops = created.collect { path -> admin.dropTable(path, true) }
            CompletableFuture.allOf(drops as CompletableFuture[]).get(30, TimeUnit.SECONDS)
        } finally {
            try {
                admin.close()
            } finally {
                connection.close(Duration.ofSeconds(10))
            }
        }
    }
}
