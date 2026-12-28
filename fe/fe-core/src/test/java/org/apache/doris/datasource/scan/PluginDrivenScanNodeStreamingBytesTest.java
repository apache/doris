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

package org.apache.doris.datasource.scan;

import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.connector.iceberg.IcebergScanRange;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;
import org.apache.doris.datasource.split.PluginDrivenSplit;
import org.apache.doris.datasource.split.SplitAssignment;
import org.apache.doris.datasource.split.SplitGenerator;
import org.apache.doris.datasource.split.SplitProducer;
import org.apache.doris.datasource.split.SplitSource;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.spi.Split;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TExternalScanRange;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRange;
import org.apache.doris.thrift.TIcebergFileDesc;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeLocation;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TTableFormatFileDesc;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Multimap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

class PluginDrivenScanNodeStreamingBytesTest {
    @Test
    void producerBoundsSourceDrainBeforeQueueOfferAndPreservesEverySplit() throws Exception {
        AtomicInteger generated = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        ConnectorSplitSource input = new ConnectorSplitSource() {
            @Override
            public boolean hasNext() {
                return generated.get() < 40;
            }

            @Override
            public ConnectorScanRange next() {
                int identity = generated.getAndIncrement();
                String payload = Integer.toString(identity) + "x".repeat(2 << 20);
                return new ConnectorScanRange() {
                    @Override
                    public long getStart() {
                        return identity;
                    }

                    public long estimatedRetainedSizeInBytes() {
                        return 512L + 2L * payload.length();
                    }

                    @Override
                    public Map<String, String> getProperties() {
                        return Map.of();
                    }

                    @Override
                    public void populateRangeParams(TTableFormatFileDesc table, TFileRangeDesc range) {
                        table.setIcebergParams(new TIcebergFileDesc().setSerializedSplit(payload));
                    }
                };
            }

            @Override
            public void close() {
                closed.incrementAndGet();
            }
        };
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        FederationBackendPolicy policy = Mockito.mock(FederationBackendPolicy.class);
        Mockito.when(policy.computeScanRangeAssignment(Mockito.any())).thenAnswer(call -> {
            Multimap<Backend, Split> assigned = ArrayListMultimap.create();
            assigned.putAll(backend, call.<List<Split>>getArgument(0));
            return assigned;
        });
        SplitAssignment assignment = new SplitAssignment(policy, Mockito.mock(SplitGenerator.class),
                (be, props, split, keys, admission) -> {
                    TFileRangeDesc range = new TFileRangeDesc().setPath("metadata-" + split.getStart());
                    TTableFormatFileDesc table = new TTableFormatFileDesc();
                    ((PluginDrivenSplit) split).getConnectorScanRange().populateRangeParams(table, range);
                    range.setTableFormatParams(table);
                    return new TScanRangeLocations().setLocations(List.of(new TScanRangeLocation()
                            .setBackendId(split.getStart()).setServer(new TNetworkAddress("127.0.0.1", 9050))))
                            .setScanRange(new TScanRange().setExtScanRange(new TExternalScanRange()
                                    .setFileScanRange(new TFileScanRange().setRanges(List.of(range)))));
                }, Map.of(), List.of(), true, 1024, 1024);
        SplitProducer.BatchSource source = streamingSource(input, assignment);
        Queue<Runnable> tasks = new ArrayDeque<>();
        new SplitProducer(assignment, tasks::add, source, failure -> {
            if (failure != null) {
                throw new AssertionError(failure);
            }
            assignment.finishSchedule();
        }).start();
        try {
            runUntilIdle(tasks);
            Assertions.assertTrue(generated.get() <= 20,
                    "Count-sized source staging must not drain all 40 large payloads before queue backpressure");
            Set<Long> received = new HashSet<>();
            SplitSource consumer = new SplitSource(backend, assignment, 1000);
            for (int fetch = 0; fetch < 100; fetch++) {
                List<TScanRangeLocations> batch = consumer.getNextBatch(1024);
                for (TScanRangeLocations range : batch) {
                    Assertions.assertTrue(received.add(range.getLocations().get(0).getBackendId()));
                }
                runUntilIdle(tasks);
                if (batch.isEmpty()) {
                    break;
                }
            }
            Assertions.assertEquals(40, received.size());
            Assertions.assertEquals(40, generated.get());
            Assertions.assertEquals(1, closed.get());
        } finally {
            assignment.stop();
            runUntilIdle(tasks);
        }
    }

    @Test
    void largeIcebergPartitionEndsStagingBeforeReadingTheNextFile() throws Exception {
        SplitAssignment assignment = Mockito.mock(SplitAssignment.class);
        Mockito.when(assignment.getSplitBatchSize()).thenReturn(8);
        Mockito.when(assignment.needMoreSplit()).thenReturn(true);
        ConnectorSplitSource input = Mockito.mock(ConnectorSplitSource.class);
        AtomicInteger generated = new AtomicInteger();
        Mockito.when(input.hasNext()).thenAnswer(ignored -> generated.get() < 2);
        Mockito.when(input.next()).thenAnswer(ignored -> new IcebergScanRange.Builder()
                .path("data-" + generated.incrementAndGet() + ".parquet")
                .partitionDataJson("a".repeat(4 << 20)).build());
        try (SplitProducer.BatchSource source = streamingSource(input, assignment)) {
            // Queue backpressure starts only after this batch has been materialized.
            Assertions.assertEquals(1, source.getNextBatch().size());
            Assertions.assertEquals(1, generated.get());
            Assertions.assertEquals(1, source.getNextBatch().size());
            Assertions.assertTrue(source.getNextBatch().isEmpty());
        }
    }

    private static SplitProducer.BatchSource streamingSource(ConnectorSplitSource input, SplitAssignment assignment)
            throws Exception {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(node, "metadataRead", Optional.empty());
        Deencapsulation.setField(node, "sessionVariable", new SessionVariable());
        Deencapsulation.setField(node, "connectorSession", Mockito.mock(ConnectorSession.class));
        Deencapsulation.setField(node, "splitAssignment", assignment);
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(provider.streamSplits(Mockito.any(), Mockito.any())).thenReturn(input);
        ConnectorScanRequest request = ConnectorScanRequest.builder(Mockito.mock(ConnectorTableHandle.class),
                List.of()).build();
        // The reflection helper infers parameter types from values and rejects null arguments.
        return Deencapsulation.invoke(node, "createStreamingBatchSource",
                provider, request, new SummaryProfile());
    }

    private static void runUntilIdle(Queue<Runnable> tasks) {
        for (int turns = 0; !tasks.isEmpty() && turns < 1000; turns++) {
            tasks.remove().run();
        }
        Assertions.assertTrue(tasks.isEmpty());
    }
}
