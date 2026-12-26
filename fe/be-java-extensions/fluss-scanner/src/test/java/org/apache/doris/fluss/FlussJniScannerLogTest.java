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

package org.apache.doris.fluss;

import org.apache.doris.jni.spi.utils.OffHeap;
import org.apache.doris.jni.spi.vec.VectorTable;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.types.DataTypes;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * The scanner against a real fluss cluster started in this JVM.
 *
 * <p>Everything here is end to end on purpose. The whole job of this class is to turn what a fluss
 * cluster actually stores into what Doris's vector table expects, and both ends of that are other
 * people's formats: a test that fed it hand-built rows would only check the conversion against our own
 * idea of fluss's encoding. So the fixtures are written through the fluss client — which puts them in
 * the real arrow log format — and read back through the scanner into a real off-heap vector table.
 *
 * <p>Named {@code ...Test} rather than {@code ...ITCase}: surefire's default includes do not match
 * {@code *ITCase}, so that name would leave the class silently unexecuted with a green build.
 */
public class FlussJniScannerLogTest {

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER = FlussClusterExtension.builder()
            .setNumOfTabletServers(2)
            .build();

    /** One bucket, so a fixture's rows land in a known place and the offsets are the row numbers. */
    private static final int BUCKETS = 1;

    private static int databaseCounter;

    private static Connection connection;
    private static Admin admin;
    private static String bootstrapServers;

    private String db;

    @Test
    public void preEpochTimestampsAndNarrowReadsSurviveSchemaEvolution() throws Exception {
        TablePath path = TablePath.of(db, "before_epoch");
        admin.createTable(path, TableDescriptor.builder()
                .schema(Schema.newBuilder().column("id", DataTypes.INT())
                        .column("ts", DataTypes.TIMESTAMP(6))
                        .column("ltz", DataTypes.TIMESTAMP_LTZ(6))
                        .column("ns", DataTypes.TIMESTAMP(9))
                        .column("ns_ltz", DataTypes.TIMESTAMP_LTZ(9)).build())
                .distributedBy(BUCKETS).build(), false).get();
        TimestampNtz ts = TimestampNtz.fromMicros(-1);
        TimestampLtz ltz = TimestampLtz.fromEpochMicros(-1);
        appendRows(path, GenericRow.of(1, ts, ltz, ts, ltz));
        admin.alterTable(path, List.of(TableChange.addColumn(
                "extra", DataTypes.INT(), null, TableChange.ColumnPosition.last())), false).get();
        appendRows(path, GenericRow.of(2, ts, ltz, ts, ltz, 20));
        Assertions.assertArrayEquals(new Object[][] {{1}, {2}},
                scanAll(path, columns("id", "int"), 0, 2, 1));
        Assertions.assertArrayEquals(new Object[][] {{20}},
                scanAll(path, columns("extra", "int"), 1, 2, 1));
        LocalDateTime beforeEpoch = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999999000);
        Assertions.assertArrayEquals(new Object[][] {
                {beforeEpoch, beforeEpoch, beforeEpoch, beforeEpoch, null},
                {beforeEpoch, beforeEpoch, beforeEpoch, beforeEpoch, 20}},
                scanAll(path, columns("ts", "datetimev2(6)", "ltz", "timestamptz(6)",
                        "ns", "datetimev2(6)", "ns_ltz", "timestamptz(6)", "extra", "int"),
                        0, 2, 1));
    }

    @Test
    public void newlyAddedColumnProjectsNullFromEarlierBatches() throws Exception {
        TablePath path = TablePath.of(db, "log_add_column");
        createIntTable(path);
        appendInts(path, 1, 3);
        admin.alterTable(path, List.of(TableChange.addColumn(
                "extra", DataTypes.INT(), null, TableChange.ColumnPosition.last())), false).get();
        appendRows(path, GenericRow.of(3, 30));
        Assertions.assertArrayEquals(new Object[][] {{null, 1}, {null, 2}, {30, 3}},
                scanAll(path, columns("extra", "int", "id", "int"), 0, 3, 1));
        Assertions.assertArrayEquals(new Object[][] {{null}, {null}, {30}},
                scanAll(path, columns("extra", "int"), 0, 3, 2));
        // Reopening at offset zero would return the first row twice across adjacent ranges.
        Assertions.assertArrayEquals(new Object[][] {{2, null}, {3, 30}},
                scanAll(path, columns("id", "int", "extra", "int"), 1, 3, 2));
    }

    @Test
    public void cachedRangeSurvivesTabletLeaderFailover() throws Exception {
        TablePath path = TablePath.of(db, "replicated_log");
        admin.createTable(path, TableDescriptor.builder()
                .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 2)
                .distributedBy(BUCKETS).build(), false).get();
        TableInfo info = admin.getTableInfo(path).get();
        TableBucket bucket = new TableBucket(info.getTableId(), 0);
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(
                () -> FLUSS_CLUSTER.waitLeaderAndIsrReady(bucket).isr().size() == 2);
        appendInts(path, 0, 3);
        Map<String, String> planned = plannedMetadataParams(path, info);
        Object[][] expected = {{0}, {1}, {2}};
        Assertions.assertArrayEquals(expected, scanAll(path, planned, 0, 3, 1));

        int leader = FLUSS_CLUSTER.waitAndGetLeader(bucket);
        FLUSS_CLUSTER.stopTabletServer(leader);
        try {
            Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> {
                int current = FLUSS_CLUSTER.waitAndGetLeader(bucket);
                return current >= 0 && current != leader;
            });
            Assertions.assertArrayEquals(expected, scanAll(path, planned, 0, 3, 1));
        } finally {
            FLUSS_CLUSTER.startTabletServer(leader);
        }
    }

    @Test
    public void directProbeDistinguishesReadableLogFromEmptyEndOffset() throws Exception {
        TablePath tablePath = TablePath.of(db, "probe_log");
        admin.createTable(tablePath, TableDescriptor.builder()
                .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                .distributedBy(BUCKETS)
                .build(), true).get();
        appendRows(tablePath, GenericRow.of(1));
        Table table = connection.getTable(tablePath);
        TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
        FlussLogRangeProbe probe = new FlussLogRangeProbe(
                (FlussConnection) connection, bucket);

        Assertions.assertTrue(probe.probe(0L).mayBeReadable);
        BoundedLogRecords.ProbeResult atEnd = probe.probe(1L);
        Assertions.assertFalse(atEnd.mayBeReadable);
        Assertions.assertTrue(atEnd.highWatermark >= 1L);
    }

    @BeforeAll
    public static void connectToCluster() {
        OffHeap.setTesting();
        bootstrapServers = FLUSS_CLUSTER.getBootstrapServers();
        connection = ConnectionFactory.createConnection(FLUSS_CLUSTER.getClientConfig());
        admin = connection.getAdmin();
    }

    @AfterAll
    public static void disconnect() throws Exception {
        // Fluss 1.0 leaves the admin's metadata refresh executor to its caller.
        try (Connection ownedConnection = connection; Admin ownedAdmin = admin) {
            // Close the admin before its underlying connection.
        }
    }

    @BeforeEach
    public void createDatabase() throws Exception {
        // The cluster extension drops every non-built-in database after each test.
        db = "doris_fluss_scanner_test_" + (++databaseCounter);
        admin.createDatabase(db, DatabaseDescriptor.EMPTY, true).get();
    }

    // ---------------------------------------------------------------- values

    /**
     * Every type the connector maps, written by fluss and read back through the scanner, plus an
     * all-null row. The null row is not padding: a fluss column read through the wrong accessor often
     * still produces a plausible value for real data and only misbehaves on null, and a value that is
     * null on the way in but not on the way out is the failure this catches.
     */
    @Test
    public void everyMappedTypeSurvivesTheRoundTrip() throws Exception {
        TablePath tablePath = TablePath.of(db, "all_types");
        admin.createTable(tablePath, TableDescriptor.builder()
                .schema(Schema.newBuilder()
                        .column("c_boolean", DataTypes.BOOLEAN())
                        .column("c_tinyint", DataTypes.TINYINT())
                        .column("c_smallint", DataTypes.SMALLINT())
                        .column("c_int", DataTypes.INT())
                        .column("c_bigint", DataTypes.BIGINT())
                        .column("c_float", DataTypes.FLOAT())
                        .column("c_double", DataTypes.DOUBLE())
                        .column("c_char", DataTypes.CHAR(5))
                        .column("c_string", DataTypes.STRING())
                        .column("c_decimal", DataTypes.DECIMAL(20, 4))
                        .column("c_date", DataTypes.DATE())
                        .column("c_timestamp", DataTypes.TIMESTAMP(6))
                        .column("c_timestamp_ltz", DataTypes.TIMESTAMP_LTZ(6))
                        .column("c_binary", DataTypes.BINARY(4))
                        .column("c_bytes", DataTypes.BYTES())
                        .build())
                .distributedBy(BUCKETS)
                .build(), true).get();

        LocalDateTime timestamp = LocalDateTime.of(2026, 8, 2, 12, 34, 56, 123456000);
        Instant instant = Instant.parse("2026-08-02T04:34:56.123456Z");
        appendRows(tablePath,
                GenericRow.of(true, (byte) 1, (short) 2, 3, 4L, 5.5f, 6.5d,
                        BinaryString.fromString("abcde"), BinaryString.fromString("hello"),
                        Decimal.fromBigDecimal(new BigDecimal("12345.6789"), 20, 4),
                        (int) LocalDate.of(2026, 8, 2).toEpochDay(),
                        TimestampNtz.fromLocalDateTime(timestamp),
                        TimestampLtz.fromInstant(instant),
                        new byte[] {1, 2, 3, 4}, new byte[] {9, 8}),
                GenericRow.of(null, null, null, null, null, null, null, null, null, null, null,
                        null, null, null, null));

        Object[][] rows = scanAll(tablePath, columns(
                "c_boolean", "boolean",
                "c_tinyint", "tinyint",
                "c_smallint", "smallint",
                "c_int", "int",
                "c_bigint", "bigint",
                "c_float", "float",
                "c_double", "double",
                "c_char", "char(5)",
                "c_string", "string",
                "c_decimal", "decimal(20,4)",
                "c_date", "datev2",
                "c_timestamp", "datetimev2(6)",
                "c_timestamp_ltz", "timestamptz(6)",
                "c_binary", "varbinary",
                "c_bytes", "varbinary"), 0, 2, 1024);

        Assertions.assertEquals(2, rows.length);
        Object[] row = rows[0];
        Assertions.assertEquals(true, row[0]);
        Assertions.assertEquals((byte) 1, row[1]);
        Assertions.assertEquals((short) 2, row[2]);
        Assertions.assertEquals(3, row[3]);
        Assertions.assertEquals(4L, row[4]);
        Assertions.assertEquals(5.5f, row[5]);
        Assertions.assertEquals(6.5d, row[6]);
        Assertions.assertEquals("abcde", row[7]);
        Assertions.assertEquals("hello", row[8]);
        Assertions.assertEquals(new BigDecimal("12345.6789"), row[9]);
        Assertions.assertEquals(LocalDate.of(2026, 8, 2), row[10]);
        Assertions.assertEquals(timestamp, row[11]);
        // TIMESTAMPTZ is carried as the UTC wall clock of the instant, not the session zone's.
        Assertions.assertEquals(LocalDateTime.ofInstant(instant, java.time.ZoneOffset.UTC), row[12]);
        // Content of the two binary columns is asserted separately, through the STRING mapping: the
        // VARBINARY read-BACK in java-common (VectorColumn.getBytesVarbinary) decodes a StringView
        // layout that nothing writes -- appendVarbinary and BE's _fill_varbinary_column both use
        // [len:long][addr:long] -- so it cannot be used to check a value. What it does show here is
        // that the column arrived non-null, and the all-null row below that it can be null.
        Assertions.assertNotNull(row[13]);
        Assertions.assertNotNull(row[14]);

        for (int i = 0; i < row.length; i++) {
            Assertions.assertNull(rows[1][i], "column " + i + " of the all-null row came back non-null");
        }
    }

    /**
     * Fluss BYTES maps to Doris STRING unless the catalog opts into VARBINARY, and BINARY is
     * fixed-width where BYTES is not — so which fluss accessor a column needs is a property of the
     * fluss type, not of the Doris one it was mapped to. Both are read here through the STRING
     * mapping, which is also the only read-back path that can check a byte value at all (see the
     * java-common note in the round-trip test above).
     */
    @Test
    public void binaryAndBytesReadAsStringsGiveTheirBytes() throws Exception {
        TablePath tablePath = TablePath.of(db, "bytes_as_string");
        admin.createTable(tablePath, TableDescriptor.builder()
                .schema(Schema.newBuilder()
                        .column("c_bytes", DataTypes.BYTES())
                        .column("c_binary", DataTypes.BINARY(2))
                        .column("c_char", DataTypes.CHAR(2))
                        .build())
                .distributedBy(BUCKETS)
                .build(), true).get();
        appendRows(tablePath, GenericRow.of(new byte[] {(byte) 'h', (byte) 'i'},
                new byte[] {(byte) 'o', (byte) 'k'}, BinaryString.fromString("ab")));

        Object[][] rows = scanAll(tablePath,
                columns("c_bytes", "string", "c_binary", "string", "c_char", "string"), 0, 1, 1024);

        Assertions.assertArrayEquals(new Object[] {"hi", "ok", "ab"}, rows[0]);
    }

    @Test
    public void nestedTypesComeBackWithTheirStructure() throws Exception {
        TablePath tablePath = TablePath.of(db, "nested_types");
        admin.createTable(tablePath, TableDescriptor.builder()
                .schema(Schema.newBuilder()
                        .column("c_array", DataTypes.ARRAY(DataTypes.INT()))
                        .column("c_map", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()))
                        .column("c_struct", DataTypes.ROW(
                                DataTypes.FIELD("a", DataTypes.INT()),
                                DataTypes.FIELD("b", DataTypes.STRING())))
                        .build())
                .distributedBy(BUCKETS)
                .build(), true).get();

        Map<Object, Object> map = new LinkedHashMap<>();
        map.put(BinaryString.fromString("k1"), 1);
        map.put(BinaryString.fromString("k2"), 2);
        appendRows(tablePath,
                GenericRow.of(new GenericArray(new int[] {10, 20, 30}), new GenericMap(map),
                        GenericRow.of(7, BinaryString.fromString("inner"))),
                // A shorter array right after a longer one: the value wrappers are cached by position
                // and reused across rows, so a stale wrapper would surface as a phantom fourth element.
                GenericRow.of(new GenericArray(new int[] {40}),
                        new GenericMap(Collections.singletonMap(BinaryString.fromString("k3"), 3)),
                        GenericRow.of(8, BinaryString.fromString("other"))));

        Object[][] rows = scanAll(tablePath, columns(
                "c_array", "array<int>",
                "c_map", "map<string,int>",
                "c_struct", "struct<a:int,b:string>"), 0, 2, 1024);

        Assertions.assertEquals(2, rows.length);
        Assertions.assertEquals("[10, 20, 30]", String.valueOf(rows[0][0]));
        Assertions.assertEquals("{k1=1, k2=2}", String.valueOf(rows[0][1]));
        Assertions.assertEquals("{a=7, b=inner}", String.valueOf(rows[0][2]));
        Assertions.assertEquals("[40]", String.valueOf(rows[1][0]));
        Assertions.assertEquals("{k3=3}", String.valueOf(rows[1][1]));
        Assertions.assertEquals("{a=8, b=other}", String.valueOf(rows[1][2]));
    }

    // ---------------------------------------------------------------- projection and bounds

    /**
     * The projection is by name, in the order Doris asked for — which is not the table's order. Passing
     * the table's own order through instead would silently transpose columns of the same type.
     */
    @Test
    public void projectionFollowsTheRequestedNamesAndOrder() throws Exception {
        TablePath tablePath = TablePath.of(db, "projection");
        admin.createTable(tablePath, TableDescriptor.builder()
                .schema(Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.INT())
                        .build())
                .distributedBy(BUCKETS)
                .build(), true).get();
        appendRows(tablePath, GenericRow.of(1, 2, 3));

        Object[][] rows = scanAll(tablePath, columns("c", "int", "a", "int"), 0, 1, 1024);

        Assertions.assertEquals(1, rows.length);
        Assertions.assertArrayEquals(new Object[] {3, 1}, rows[0]);
    }

    /**
     * A query can ask for no column of this scanner at all: {@code select dt, count(*) ... group by dt}
     * over a partitioned table needs only the partition column, and BE materializes that one from the
     * range. Fluss refuses an empty projection, so the scanner has to stand something in for it and
     * still report how many rows the range held — answering 0 rows would turn a populated partition
     * into an empty one.
     */
    @Test
    public void projectingNoColumnStillCountsTheRows() throws Exception {
        TablePath tablePath = TablePath.of(db, "no_projection");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 7);

        Object[][] rows = scanAll(tablePath, columns(), 0, 7, 1024);

        Assertions.assertEquals(7, rows.length);
        Assertions.assertEquals(0, rows[0].length, "a column was returned for an empty projection");
    }

    /** The range is half-open: rows at or past the stopping offset belong to nobody's scan yet. */
    @Test
    public void theStoppingOffsetBoundsTheRead() throws Exception {
        TablePath tablePath = TablePath.of(db, "bounded");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 10);

        Object[][] rows = scanAll(tablePath, columns("id", "int"), 0, 4, 1024);

        Assertions.assertEquals(4, rows.length);
        Assertions.assertArrayEquals(new Object[] {0}, rows[0]);
        Assertions.assertArrayEquals(new Object[] {3}, rows[3]);
    }

    @Test
    public void theStartingOffsetSkipsWhatCameBefore() throws Exception {
        TablePath tablePath = TablePath.of(db, "start_offset");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 10);

        Object[][] rows = scanAll(tablePath, columns("id", "int"), 6, 10, 1024);

        Assertions.assertEquals(4, rows.length);
        Assertions.assertArrayEquals(new Object[] {6}, rows[0]);
        Assertions.assertArrayEquals(new Object[] {9}, rows[3]);
    }

    /** Rows written after planning are past the stopping offset and must not leak into the scan. */
    @Test
    public void rowsWrittenAfterPlanningAreNotRead() throws Exception {
        TablePath tablePath = TablePath.of(db, "late_rows");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 5);
        // Planning would have stopped at 5; these arrive afterwards, inside the same fetched batch range.
        appendInts(tablePath, 100, 105);

        Object[][] rows = scanAll(tablePath, columns("id", "int"), 0, 5, 1024);

        Assertions.assertEquals(5, rows.length);
        Assertions.assertArrayEquals(new Object[] {4}, rows[4]);
    }

    /** Doris pulls fixed-size batches; the range's rows must arrive whole across several of them. */
    @Test
    public void rangeLargerThanOneBatchIsReadAcrossBatches() throws Exception {
        TablePath tablePath = TablePath.of(db, "batched");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 25);

        Object[][] rows = scanAll(tablePath, columns("id", "int"), 0, 25, 10);

        Assertions.assertEquals(25, rows.length);
        for (int i = 0; i < 25; i++) {
            Assertions.assertArrayEquals(new Object[] {i}, rows[i], "row " + i);
        }
    }

    /**
     * A partitioned table is addressed by partition id plus bucket. Subscribing without the partition
     * would read the wrong bucket entirely.
     */
    @Test
    public void partitionedTableIsReadThroughItsPartitionId() throws Exception {
        TablePath tablePath = TablePath.of(db, "partitioned");
        admin.createTable(tablePath, TableDescriptor.builder()
                .schema(Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .build())
                .partitionedBy("dt")
                .distributedBy(BUCKETS)
                .build(), true).get();
        admin.createPartition(tablePath,
                new PartitionSpec(Collections.singletonMap("dt", "2026_08_02")), true).get();
        admin.createPartition(tablePath,
                new PartitionSpec(Collections.singletonMap("dt", "2026_08_03")), true).get();
        try (Table table = connection.getTable(tablePath)) {
            AppendWriter writer = table.newAppend().createWriter();
            writer.append(GenericRow.of(1, BinaryString.fromString("2026_08_02")));
            writer.append(GenericRow.of(2, BinaryString.fromString("2026_08_03")));
            writer.flush();
        }
        long partitionId = admin.listPartitionInfos(tablePath).get().stream()
                .filter(p -> p.getPartitionName().equals("2026_08_03"))
                .findFirst().orElseThrow(AssertionError::new)
                .getPartitionId();

        Map<String, String> params = params(tablePath, columns("id", "int"), 0, 1);
        params.put("fluss.partition_id", String.valueOf(partitionId));
        Object[][] rows = runScanner(params, 1024);

        Assertions.assertEquals(1, rows.length);
        Assertions.assertArrayEquals(new Object[] {2}, rows[0]);
    }

    // ---------------------------------------------------------------- lifecycle and fail-loud

    /**
     * A fluss connection owns netty and metadata-updater threads, and a BE runs scanners for the life of
     * the process. Ranges read one after another borrow one connection from the pool instead of opening
     * one each; the pool keeps it, threads and all, while it is idle, and once the pool closes it the
     * threads go.
     */
    @Test
    public void rangesReadOneAfterAnotherShareAConnectionWhoseThreadsGoWhenItIsClosed() throws Exception {
        TablePath tablePath = TablePath.of(db, "threads");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 3);
        // Start from an empty pool - earlier tests leave their connections idle in it - so that the
        // first range below has to open the connection the others borrow.
        FlussConnectionPool.INSTANCE.closeIdleLongerThan(0);
        int before = settledClientThreads();

        List<String> opened = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            FlussJniScanner scanner = new FlussJniScanner(1024, params(tablePath, columns("id", "int"), 0, 3));
            scanner.open();
            while (scanner.getNextBatchMeta() != 0) {
                scanner.resetTable();
            }
            scanner.releaseTable();
            opened.add(scanner.getStatistics().get("counter:FlussJniConnectionsOpened"));
            scanner.close();
        }
        Assertions.assertEquals(Arrays.asList("1", "0", "0", "0"), opened, "connections opened, range by range");
        Assertions.assertEquals(1, FlussConnectionPool.INSTANCE.idleCount());
        Assertions.assertTrue(countClientThreads() > before, "the idle connection has no threads of its own");

        FlussConnectionPool.INSTANCE.closeIdleLongerThan(0);
        long deadline = System.currentTimeMillis() + 30_000;
        while (countClientThreads() > before && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
        }
        Assertions.assertTrue(countClientThreads() <= before,
                "fluss client threads leaked: " + before + " before, " + countClientThreads() + " after");
    }

    /**
     * A connection serves one range at a time, so the scanner opens it with one network thread rather
     * than fluss's default four; a catalog that sets the number keeps it. Netty starts a thread for each
     * server a connection reaches, up to that number. A range contacts at least the coordinator and a
     * tablet server, enough to reach either the one-thread or two-thread cap exercised here.
     */
    @Test
    public void connectionRunsOneNetworkThreadUnlessTheCatalogSetsTheNumber() throws Exception {
        TablePath tablePath = TablePath.of(db, "network_threads");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 3);
        FlussConnectionPool.INSTANCE.closeIdleLongerThan(0);
        int before = settledClientThreads();

        scanAll(tablePath, columns("id", "int"), 0, 3, 1024);
        Assertions.assertEquals(1, FlussConnectionPool.INSTANCE.idleCount());
        Assertions.assertEquals(before + 1, settledClientThreads(), "network threads of the default connection");

        Map<String, String> params = params(tablePath, columns("id", "int"), 0, 3);
        params.put("fluss.client.netty.client.num-network-threads", "2");
        runScanner(params, 1024);
        Assertions.assertEquals(2, FlussConnectionPool.INSTANCE.idleCount(),
                "the setting opened a connection of its own");
        Assertions.assertEquals(before + 3, settledClientThreads(), "network threads of both connections");

        FlussConnectionPool.INSTANCE.closeIdleLongerThan(0);
    }

    /**
     * Only a range read to its end gives its connection back. One closed early - a LIMIT, a cancel - may
     * still have work in flight on it, and one that failed may have failed because of it; either way the
     * next range opens a connection of its own.
     */
    @Test
    public void rangeClosedBeforeItsEndOrFailedDoesNotGiveItsConnectionBack() throws Exception {
        TablePath tablePath = TablePath.of(db, "early_close");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 3);
        FlussConnectionPool.INSTANCE.closeIdleLongerThan(0);

        // One row of three, then closed.
        FlussJniScanner early = new FlussJniScanner(1, params(tablePath, columns("id", "int"), 0, 3));
        early.open();
        Assertions.assertNotEquals(0, early.getNextBatchMeta());
        early.releaseTable();
        early.close();
        Assertions.assertEquals(0, FlussConnectionPool.INSTANCE.idleCount(), "a range closed early gave back");

        // Opened, then failed: the column is not in the table.
        Assertions.assertThrows(Exception.class,
                () -> runScanner(params(tablePath, columns("nope", "int"), 0, 3), 1024));
        Assertions.assertEquals(0, FlussConnectionPool.INSTANCE.idleCount(), "a range that failed gave back");

        scanAll(tablePath, columns("id", "int"), 0, 3, 1024);
        Assertions.assertEquals(1, FlussConnectionPool.INSTANCE.idleCount(), "a range read to its end did not");
    }

    /**
     * A range gives its connection back to the pool rather than closing it, and closing one waits out
     * netty's two-second graceful shutdown: closing the scanner must not wait for anything of the kind.
     */
    @Test
    public void closingTheScannerDoesNotWaitForItsConnectionToShutDown() throws Exception {
        TablePath tablePath = TablePath.of(db, "close_latency");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 3);

        FlussJniScanner scanner = new FlussJniScanner(1024, params(tablePath, columns("id", "int"), 0, 3));
        scanner.open();
        while (scanner.getNextBatchMeta() != 0) {
            scanner.resetTable();
        }
        scanner.releaseTable();
        long start = System.nanoTime();
        scanner.close();
        long closeMillis = (System.nanoTime() - start) / 1_000_000;
        Assertions.assertTrue(closeMillis < 1000, "closing the scanner took " + closeMillis + " ms");
    }

    /** An unreadable range must name what is wrong, not hand fluss a null and fail somewhere inside. */
    @Test
    public void missingParameterIsNamed() {
        Map<String, String> params = params(TablePath.of(db, "x"), columns("id", "int"), 0, 1);
        params.remove("fluss.bucket_id");

        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new FlussJniScanner(1024, params).open());
        Assertions.assertTrue(e.getMessage().contains("fluss.bucket_id"), e.getMessage());
    }

    /**
     * A union read of a primary-key table puts a fourth range type on the wire — the suppression
     * descriptor that rides along with a lake split — and BE's C++ side is the only reader of it. One
     * arriving here means a lake split was handed to this scanner, which would return no rows at all
     * for a split that holds many.
     */
    @Test
    public void rangeTypeThisScannerDoesNotReadIsRefused() {
        Map<String, String> params = params(TablePath.of(db, "x"), columns("id", "int"), 0, 1);
        params.put("fluss.range_type", "LAKE_SUPPRESS");

        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new FlussJniScanner(1024, params));
        Assertions.assertTrue(e.getMessage().contains("LAKE_SUPPRESS"), e.getMessage());
    }

    /** A column dropped between planning and reading must say so, not read a neighbouring column. */
    @Test
    public void columnThatIsNoLongerThereIsNamed() throws Exception {
        TablePath tablePath = TablePath.of(db, "missing_column");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 1);

        Exception e = Assertions.assertThrows(Exception.class,
                () -> runScanner(params(tablePath, columns("nope", "int"), 0, 1), 1024));
        Assertions.assertTrue(rootMessage(e).contains("nope"), rootMessage(e));
    }

    /**
     * Table infos are kept from one range to the next ({@link FlussTableInfoCache}), so a range can find
     * the info an earlier range kept from before a column was added. Newly planned ranges reload that info,
     * including those projecting only the existing column, and can read the added column as well.
     */
    @Test
    public void columnAddedAfterAnEarlierRangeIsFound() throws Exception {
        TablePath tablePath = TablePath.of(db, "added_column");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 1);
        Map<String, String> planned = plannedMetadataParams(tablePath, admin.getTableInfo(tablePath).get());
        Assertions.assertEquals(1, scanAll(tablePath, planned, 0, 1, 1024).length);

        admin.alterTable(tablePath, Collections.singletonList(TableChange.addColumn(
                "extra", DataTypes.INT(), null, TableChange.ColumnPosition.last())), false).get();
        appendRows(tablePath, GenericRow.of(1, 7));

        planned = plannedMetadataParams(tablePath, admin.getTableInfo(tablePath).get());
        Object[][] kept = scanAll(tablePath, planned, 0, 2, 1024);
        Assertions.assertArrayEquals(new Object[][] {{0}, {1}}, kept);
        planned.putAll(columns("id", "int", "extra", "int"));
        Object[][] reloaded = scanAll(tablePath, planned, 1, 2, 1024);
        Assertions.assertArrayEquals(new Object[][] {{1, 7}}, reloaded);
    }

    @Test
    public void stalePlannedTableIdentityFailsInsteadOfReadingAnotherTable() throws Exception {
        TablePath tablePath = TablePath.of(db, "planned_identity");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 1);
        Map<String, String> requested = columns("id", "int");
        requested.put("fluss.table_id", String.valueOf(admin.getTableInfo(tablePath).get().getTableId() + 1));
        IOException failure = Assertions.assertThrows(IOException.class,
                () -> scanAll(tablePath, requested, 0, 1, 1024));
        Assertions.assertTrue(rootMessage(failure).contains("identity or schema changed"), rootMessage(failure));
    }

    @Test
    public void disabledMetadataCacheRejectsStalePlannedIdentity() throws Exception {
        TablePath tablePath = TablePath.of(db, "uncached_planned_identity");
        createIntTable(tablePath);
        appendInts(tablePath, 0, 1);
        TableInfo info = admin.getTableInfo(tablePath).get();
        for (String ttl : Arrays.asList("0", "-1")) {
            Map<String, String> planned = columns("id", "int");
            planned.put("fluss.metadata.cache.ttl.sec", ttl);
            planned.put("fluss.table_id", String.valueOf(info.getTableId()));
            planned.put("fluss.schema_id", String.valueOf(info.getSchemaId()));
            Assertions.assertArrayEquals(new Object[][] {{0}}, scanAll(tablePath, planned, 0, 1, 1024));
            for (String key : Arrays.asList("fluss.table_id", "fluss.schema_id")) {
                Map<String, String> stale = new HashMap<>(planned);
                stale.put(key, String.valueOf(Long.parseLong(planned.get(key)) + 1));
                IOException failure = Assertions.assertThrows(IOException.class,
                        () -> scanAll(tablePath, stale, 0, 1, 1024));
                Assertions.assertTrue(rootMessage(failure).contains("identity or schema changed"),
                        rootMessage(failure));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1"})
    public void feMetadataTtlCanDisableReuseOfAnAlreadyCachedTable(String ttl) throws Exception {
        TablePath tablePath = TablePath.of(db, "disabled_metadata_cache");
        createIntTable(tablePath);
        TableInfo info = admin.getTableInfo(tablePath).get();
        Map<String, String> planned = plannedMetadataParams(tablePath, info);
        TableInfo cached = openTableInfo(planned);
        Assertions.assertSame(cached, openTableInfo(planned));

        // Use FE's wire key independently of the scanner constant to catch parameter-name drift.
        planned.put("fluss.metadata.cache.ttl.sec", ttl);
        TableInfo live = openTableInfo(planned);
        Assertions.assertNotSame(cached, live, "disabled TTL must bypass an existing cache entry");
        Assertions.assertEquals(info.getTableId(), live.getTableId());
        Assertions.assertEquals(info.getSchemaId(), live.getSchemaId());
    }

    @Test
    public void feMetadataTtlControlsWhenScannerMetadataExpires() throws Exception {
        TablePath tablePath = TablePath.of(db, "short_metadata_cache");
        createIntTable(tablePath);
        Map<String, String> planned = plannedMetadataParams(tablePath, admin.getTableInfo(tablePath).get());
        planned.put("fluss.metadata.cache.ttl.sec", "1");
        TableInfo cached = openTableInfo(planned);

        Awaitility.await().pollInterval(Duration.ofMillis(250)).atMost(Duration.ofSeconds(5))
                .until(() -> openTableInfo(planned) != cached);
    }

    @Test
    public void feMetadataTtlCanShortenAnAlreadyCachedEntry() throws Exception {
        TablePath tablePath = TablePath.of(db, "shortened_metadata_cache");
        createIntTable(tablePath);
        Map<String, String> planned = plannedMetadataParams(tablePath, admin.getTableInfo(tablePath).get());
        TableInfo cached = openTableInfo(planned);
        Assertions.assertSame(cached, openTableInfo(planned));

        planned.put("fluss.metadata.cache.ttl.sec", "1");
        Awaitility.await().pollInterval(Duration.ofMillis(250)).atMost(Duration.ofSeconds(5))
                .until(() -> openTableInfo(planned) != cached);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fluss.table_id", "fluss.schema_id", "both"})
    public void missingPlannedIdentityDoesNotReuseMetadataFromAnotherScan(String omitted) throws Exception {
        TablePath tablePath = TablePath.of(db, "legacy_metadata_cache");
        createIntTable(tablePath);
        TableInfo original = admin.getTableInfo(tablePath).get();
        Map<String, String> planned = plannedMetadataParams(tablePath, original);
        TableInfo cached = openTableInfo(planned);
        Assertions.assertSame(cached, openTableInfo(planned));

        if ("fluss.schema_id".equals(omitted)) {
            admin.alterTable(tablePath, Collections.singletonList(TableChange.addColumn(
                    "extra", DataTypes.INT(), null, TableChange.ColumnPosition.last())), false).get();
        } else {
            admin.dropTable(tablePath, false).get();
            createIntTable(tablePath);
        }
        TableInfo current = admin.getTableInfo(tablePath).get();
        planned = plannedMetadataParams(tablePath, current);
        if ("both".equals(omitted)) {
            planned.remove("fluss.table_id");
            planned.remove("fluss.schema_id");
        } else {
            planned.remove(omitted);
        }

        TableInfo opened = openTableInfo(planned);
        Assertions.assertEquals(current.getTableId(), opened.getTableId());
        Assertions.assertEquals(current.getSchemaId(), opened.getSchemaId());
        Assertions.assertEquals(current.getRowType(), opened.getRowType());
    }

    // ---------------------------------------------------------------- helpers

    private static Map<String, String> plannedMetadataParams(TablePath tablePath, TableInfo info) {
        Map<String, String> planned = params(tablePath, columns("id", "int"), 0, 0);
        planned.put("fluss.table_id", String.valueOf(info.getTableId()));
        planned.put("fluss.schema_id", String.valueOf(info.getSchemaId()));
        planned.put("fluss.metadata.cache.ttl.sec", "600");
        return planned;
    }

    private static TableInfo openTableInfo(Map<String, String> planned) throws Exception {
        FlussJniScanner scanner = new FlussJniScanner(1024, planned);
        try {
            scanner.open();
            // Inspect metadata before fetching so a stale table ID fails here instead of waiting on its log.
            Field tableField = FlussJniScanner.class.getDeclaredField("table");
            tableField.setAccessible(true);
            return ((Table) tableField.get(scanner)).getTableInfo();
        } finally {
            scanner.releaseTable();
            scanner.close();
        }
    }

    private static String rootMessage(Throwable e) {
        StringBuilder message = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) {
            message.append(t.getMessage()).append(" | ");
        }
        return message.toString();
    }

    /**
     * The client thread count once it has stopped changing: connections that are closing hold their
     * threads through netty's two-second quiet period, so it has to stay put for longer than that.
     */
    private static int settledClientThreads() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000;
        int count = countClientThreads();
        long stableSince = System.currentTimeMillis();
        while (System.currentTimeMillis() - stableSince < 2_500 && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
            int now = countClientThreads();
            if (now != count) {
                count = now;
                stableSince = System.currentTimeMillis();
            }
        }
        return count;
    }

    private static int countClientThreads() {
        int count = 0;
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            // Client-side only: the embedded cluster's own threads are fluss-netty-server-*.
            if (thread.getName().startsWith("fluss-netty-client")) {
                count++;
            }
        }
        return count;
    }

    private void createIntTable(TablePath tablePath) throws Exception {
        admin.createTable(tablePath, TableDescriptor.builder()
                .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                .distributedBy(BUCKETS)
                .build(), true).get();
    }

    private void appendInts(TablePath tablePath, int fromInclusive, int toExclusive) throws Exception {
        GenericRow[] rows = new GenericRow[toExclusive - fromInclusive];
        for (int i = fromInclusive; i < toExclusive; i++) {
            rows[i - fromInclusive] = GenericRow.of(i);
        }
        appendRows(tablePath, rows);
    }

    private static void appendRows(TablePath tablePath, GenericRow... rows) throws Exception {
        try (Table table = connection.getTable(tablePath)) {
            AppendWriter writer = table.newAppend().createWriter();
            // flush() waits for completion but a failed record is reported through its future.
            CompletableFuture<?>[] writes = Arrays.stream(rows).map(writer::append)
                    .toArray(CompletableFuture<?>[]::new);
            writer.flush();
            CompletableFuture.allOf(writes).get();
        }
    }

    /** {@code name, dorisType, name, dorisType, ...} as the two params BE sends. */
    private static Map<String, String> columns(String... nameThenType) {
        List<String> names = new ArrayList<>();
        List<String> types = new ArrayList<>();
        for (int i = 0; i < nameThenType.length; i += 2) {
            names.add(nameThenType[i]);
            types.add(nameThenType[i + 1]);
        }
        Map<String, String> columns = new LinkedHashMap<>();
        columns.put("required_fields", String.join(",", names));
        columns.put("columns_types", String.join("#", types));
        return columns;
    }

    /** The merged map BE hands the scanner: the scan-level properties plus this range's. */
    private static Map<String, String> params(TablePath tablePath, Map<String, String> columns,
            long startOffset, long stopOffset) {
        Map<String, String> params = new HashMap<>(columns);
        params.put("fluss.client.bootstrap.servers", bootstrapServers);
        params.put("fluss.db_name", tablePath.getDatabaseName());
        params.put("fluss.table_name", tablePath.getTableName());
        params.put("fluss.range_type", "LOG");
        params.put("fluss.bucket_id", "0");
        params.put("fluss.log_start_offset", String.valueOf(startOffset));
        params.put("fluss.log_stop_offset", String.valueOf(stopOffset));
        params.put("time_zone", "UTC");
        return params;
    }

    private static Object[][] scanAll(TablePath tablePath, Map<String, String> columns,
            long startOffset, long stopOffset, int batchSize) throws Exception {
        return runScanner(params(tablePath, columns, startOffset, stopOffset), batchSize);
    }

    /**
     * Drives the scanner the way BE does — batch by batch until it reports none left — and returns the
     * rows it produced. {@code getMaterializedData} hands back COLUMN-major arrays, so this transposes;
     * reading it as rows would silently compare a column against a row and mostly pass on square data.
     */
    private static Object[][] runScanner(Map<String, String> params, int batchSize) throws Exception {
        List<Object[]> allRows = new ArrayList<>();
        FlussJniScanner scanner = new FlussJniScanner(batchSize, params);
        try {
            scanner.open();
            while (scanner.getNextBatchMeta() != 0) {
                VectorTable table = scanner.getTable();
                Object[][] byColumn = table.getMaterializedData();
                int rows = table.getNumRows();
                for (int row = 0; row < rows; row++) {
                    Object[] values = new Object[byColumn.length];
                    for (int column = 0; column < byColumn.length; column++) {
                        values[column] = byColumn[column][row];
                    }
                    allRows.add(values);
                }
                scanner.resetTable();
            }
        } finally {
            scanner.releaseTable();
            scanner.close();
        }
        return allRows.toArray(new Object[0][]);
    }
}
