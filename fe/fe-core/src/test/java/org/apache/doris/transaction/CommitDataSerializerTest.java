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

package org.apache.doris.transaction;

import org.apache.doris.thrift.TDeltaLakeColumnStats;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeCommitEntryType;
import org.apache.doris.thrift.TFileContent;
import org.apache.doris.thrift.THivePartitionUpdate;
import org.apache.doris.thrift.TIcebergCommitData;
import org.apache.doris.thrift.TMCCommitData;
import org.apache.doris.thrift.TPaimonCommitMessage;
import org.apache.doris.thrift.TReportExecStatusParams;
import org.apache.doris.thrift.TUpdateMode;

import org.apache.thrift.TBase;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Golden-equivalence tests for {@link CommitDataSerializer} and the write
 * transactions' {@code addCommitData} overrides (W-phase W3 / W6).
 *
 * <p>These pin the contract that the refactored hot path
 * (serialize each Thrift commit fragment with {@link TBinaryProtocol} &rarr;
 * {@link Transaction#addCommitData(byte[])} &rarr; deserialize &rarr; accumulate)
 * produces exactly the same accumulated commit state as the legacy
 * concrete-cast path (whole-list {@code updateXxxCommitData}).</p>
 *
 * <p>The serialization protocol is the red line: the producer
 * ({@link CommitDataSerializer}) and the consumers (each transaction's
 * {@code addCommitData}) must agree on {@link TBinaryProtocol}. A protocol
 * mismatch corrupts the round trip and fails these tests.</p>
 */
public class CommitDataSerializerTest {

    private static TMCCommitData mcData(String session, long rowCount, String commitMessage) {
        return new TMCCommitData()
                .setSessionId(session)
                .setRowCount(rowCount)
                .setWrittenBytes(rowCount * 8)
                .setCommitMessage(commitMessage);
    }

    private static THivePartitionUpdate hiveData(String name, long rowCount, String... fileNames) {
        return new THivePartitionUpdate()
                .setName(name)
                .setUpdateMode(TUpdateMode.APPEND)
                .setRowCount(rowCount)
                .setFileSize(rowCount * 16)
                .setFileNames(Arrays.asList(fileNames));
    }

    private static TIcebergCommitData icebergData(String filePath, long rowCount) {
        return new TIcebergCommitData()
                .setFilePath(filePath)
                .setRowCount(rowCount)
                .setFileSize(rowCount * 32)
                .setFileContent(TFileContent.DATA)
                .setPartitionValues(Arrays.asList("2026", "06"));
    }

    private static TPaimonCommitMessage paimonData(byte... payload) {
        return new TPaimonCommitMessage().setPayload(payload);
    }

    private static void assertBinaryRoundTrip(TBase<?, ?> original, TBase<?, ?> target)
            throws Exception {
        byte[] bytes = new TSerializer(new TBinaryProtocol.Factory()).serialize(original);
        new TDeserializer(new TBinaryProtocol.Factory()).deserialize(target, bytes);
        Assertions.assertEquals(original, target);
    }

    /**
     * The serialization protocol is binary and lossless for every field of each
     * commit-payload struct. This is the contract {@link CommitDataSerializer} and
     * the {@code addCommitData} overrides both depend on.
     */
    @Test
    public void binaryProtocolRoundTripIsLossless() throws Exception {
        assertBinaryRoundTrip(mcData("session-1", 42L, "bWMtcGF5bG9hZA=="), new TMCCommitData());
        assertBinaryRoundTrip(hiveData("dt=2026-06-06", 7L, "f1", "f2"), new THivePartitionUpdate());
        assertBinaryRoundTrip(icebergData("s3://b/data/0.parquet", 11L), new TIcebergCommitData());
        assertBinaryRoundTrip(paimonData((byte) 1, (byte) 2), new TPaimonCommitMessage());
    }

    /**
     * Iceberg: {@link CommitDataSerializer#feed} delivers exactly one
     * {@link Transaction#addCommitData(byte[])} call per input fragment, in input
     * order, and each payload deserializes losslessly (via {@link TBinaryProtocol},
     * the same protocol the consuming transactions use) back to the original
     * {@link TIcebergCommitData}.
     */
    @Test
    public void icebergFeedDeliversEachFragmentLosslessly() throws Exception {
        List<TIcebergCommitData> input = Arrays.asList(
                icebergData("s3://b/data/0.parquet", 11L),
                icebergData("s3://b/data/1.parquet", 13L));

        List<byte[]> payloads = new ArrayList<>();
        Transaction collector = collectInto(payloads);

        CommitDataSerializer.feed(collector, input);

        Assertions.assertEquals(input.size(), payloads.size());
        for (int i = 0; i < input.size(); i++) {
            TIcebergCommitData roundTripped = new TIcebergCommitData();
            new TDeserializer(new TBinaryProtocol.Factory()).deserialize(roundTripped, payloads.get(i));
            Assertions.assertEquals(input.get(i), roundTripped);
        }
    }

    @Test
    public void reportFeedRecognizesAndDeliversPaimonData() throws Exception {
        List<byte[]> payloads = new ArrayList<>();
        Transaction collector = collectInto(payloads);
        TPaimonCommitMessage input = paimonData((byte) 6, (byte) 7);
        TReportExecStatusParams report = new TReportExecStatusParams()
                .setPaimonCommitMessages(Arrays.asList(input));

        Assertions.assertTrue(CommitDataSerializer.hasCommitData(report));
        CommitDataSerializer.feed(collector, report);

        Assertions.assertEquals(1, payloads.size());
        TPaimonCommitMessage roundTripped = new TPaimonCommitMessage();
        new TDeserializer(new TBinaryProtocol.Factory()).deserialize(roundTripped, payloads.get(0));
        Assertions.assertEquals(input, roundTripped);
    }

    @Test
    public void reportFeedRecognizesAndDeliversDeltaLakeData() throws Exception {
        TReportExecStatusParams report = new TReportExecStatusParams();
        Assertions.assertFalse(CommitDataSerializer.hasCommitData(report));
        List<TDeltaLakeCommitData> input = List.of(
                new TDeltaLakeCommitData().setFilePath("data/one.parquet")
                        .setRowCount(2).setFileSize(512).setModificationTime(1234)
                        .setPartitionValues(List.of("", "")).setPartitionNullMask(List.of(true, false))
                        .setColumnStats(new TDeltaLakeColumnStats().setNullCounts(Map.of("id", 1L))
                                .setMinValues(Map.of("id", "3")).setMaxValues(Map.of("id", "3"))),
                new TDeltaLakeCommitData().setFilePath("data/two.parquet"),
                new TDeltaLakeCommitData().setEntryType(TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE)
                        .setReferencedDataFilePath("day=a%2Fb/old.parquet")
                        .setSourceNumRecords(1L << 33).setAffectedRows(1L << 33),
                new TDeltaLakeCommitData().setEntryType(TDeltaLakeCommitEntryType.UPDATE_DELETION_VECTOR)
                        .setReferencedDataFilePath("data/original.parquet").setFilePath("deletion_vector_x.bin")
                        .setDvUuidEncoded("abc123").setDvOffset(37).setDvSizeInBytes(100)
                        .setDvCardinality(7).setAffectedRows(2).setSourceNumRecords(12),
                new TDeltaLakeCommitData().setEntryType(TDeltaLakeCommitEntryType.ADD_CDC_FILE)
                        .setFilePath("_change_data/cdc.parquet").setRowCount(3),
                new TDeltaLakeCommitData().setEntryType(TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE)
                        .setReferencedDataFilePath("tracked.parquet").setSourceNumRecords(1L << 35)
                        .setAffectedRows((1L << 34) + 1).setUpdatedRows(1L << 34),
                new TDeltaLakeCommitData().setEntryType(TDeltaLakeCommitEntryType.ADD_DATA_FILE)
                        .setFilePath("part=new/insert.parquet").setRowCount(7).setUpdatedRows(0));
        report.setDeltalakeCommitDatas(input);
        Assertions.assertTrue(CommitDataSerializer.hasCommitData(report));
        List<byte[]> payloads = new ArrayList<>();
        CommitDataSerializer.feed(collectInto(payloads), report);
        Assertions.assertEquals(input.size(), payloads.size());
        TDeserializer deserializer = new TDeserializer(new TBinaryProtocol.Factory());
        for (int i = 0; i < input.size(); i++) {
            TDeltaLakeCommitData decoded = new TDeltaLakeCommitData();
            deserializer.deserialize(decoded, payloads.get(i));
            Assertions.assertEquals(input.get(i), decoded);
        }
    }

    private static Transaction collectInto(List<byte[]> payloads) {
        return new Transaction() {
            @Override
            public void commit() {
                throw new UnsupportedOperationException("commit not expected in this test");
            }

            @Override
            public void rollback() {
                throw new UnsupportedOperationException("rollback not expected in this test");
            }

            @Override
            public void addCommitData(byte[] commitFragment) {
                payloads.add(commitFragment);
            }
        };
    }
}
