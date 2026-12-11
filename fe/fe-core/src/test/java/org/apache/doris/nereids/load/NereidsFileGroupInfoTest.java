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

package org.apache.doris.nereids.load;

import org.apache.doris.analysis.BrokerDesc;
import org.apache.doris.analysis.StorageBackend;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.property.fileformat.AvroFileFormatProperties;
import org.apache.doris.datasource.property.fileformat.CsvFileFormatProperties;
import org.apache.doris.datasource.property.fileformat.DeferredFileFormatProperties;
import org.apache.doris.datasource.property.fileformat.FileFormatProperties;
import org.apache.doris.datasource.scan.FederationBackendPolicy;
import org.apache.doris.load.loadv2.LoadTask;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TBrokerFileStatus;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TScanRangeLocations;

import com.google.common.collect.Iterators;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

class NereidsFileGroupInfoTest {
    @Test
    void avroBulkLoadChecksEveryCandidateBeforeAssignment() throws Exception {
        NereidsBrokerFileGroup group = new NereidsBrokerFileGroup(1L, false, null,
                Lists.newArrayList("s3://bucket/data.avro"), null, null, Lists.newArrayList(),
                Lists.newArrayList(), null, null, null, null, LoadTask.MergeType.APPEND, null, -1L,
                false, false, new AvroFileFormatProperties());
        BrokerDesc broker = Mockito.mock(BrokerDesc.class);
        Mockito.when(broker.getFileType()).thenReturn(TFileType.FILE_S3);
        Mockito.when(broker.getStorageType()).thenReturn(StorageBackend.StorageType.S3);
        Backend capable = Mockito.mock(Backend.class);
        Mockito.when(capable.getConnectorCapabilities()).thenReturn(Collections.singleton("native-avro-reader"));
        FederationBackendPolicy policy = Mockito.mock(FederationBackendPolicy.class);
        Mockito.when(policy.numBackends()).thenReturn(2);
        Mockito.when(policy.getBackends()).thenReturn(List.of(capable, new Backend(2L, "127.0.0.1", 9050)));
        TBrokerFileStatus file = new TBrokerFileStatus("s3://bucket/data.avro", false, 10, false);
        NereidsFileGroupInfo info = new NereidsFileGroupInfo(1L, 2L, Mockito.mock(OlapTable.class),
                broker, group, Lists.newArrayList(file), 1, false, 1);
        info.getFileStatusAndCalcInstance(policy);
        NereidsParamCreateContext context = new NereidsParamCreateContext();
        context.fileGroup = group;
        context.params = new TFileScanRangeParams();
        List<TScanRangeLocations> locations = new ArrayList<>();
        Assertions.assertThrows(AnalysisException.class, () -> info.createScanRangeLocations(context, policy, locations));
        Mockito.verify(policy, Mockito.never()).getNextBe();
        Mockito.when(policy.getBackends()).thenReturn(List.of(capable));
        Mockito.when(policy.getNextBe()).thenReturn(capable);
        Mockito.when(capable.getHost()).thenReturn("127.0.0.1");
        info.createScanRangeLocations(context, policy, locations);
        Assertions.assertEquals(1, locations.size());
    }

    @Test
    void loadRangesCarryLiteralNullPathValueAsNull() throws Exception {
        // Splittable and unsplittable files build their ranges in different methods.
        for (boolean splittable : new boolean[] {false, true}) {
            TBrokerFileStatus fileStatus = new TBrokerFileStatus("s3://bucket/table/p=\\N/data.csv", false, 10,
                    splittable);
            List<TScanRangeLocations> locations = planCsvRanges(FileFormatProperties.FORMAT_CSV,
                    Map.of(), List.of(fileStatus), List.of("p"), 1);

            Assertions.assertEquals(1, locations.size());
            List<TFileRangeDesc> ranges = rangesOf(locations.get(0));
            Assertions.assertEquals(1, ranges.size());
            // A load keeps the meaning a literal \N had before the null flag existed: SQL NULL.
            Assertions.assertEquals(Collections.singletonList(""), ranges.get(0).getColumnsFromPath());
            Assertions.assertEquals(Collections.singletonList(true), ranges.get(0).getColumnsFromPathIsNull());
        }
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = FileFormatProperties.FORMAT_CSV)
    void loadKeepsEnclosedCsvFilesWholeAndParallel(String formatName) throws Exception {
        long fileSize = 3 * Config.min_bytes_per_broker_scanner;
        String firstPath = "s3://bucket/data1.csv";
        String secondPath = "s3://bucket/data2.csv";
        List<TBrokerFileStatus> files = List.of(new TBrokerFileStatus(firstPath, false, fileSize, true),
                new TBrokerFileStatus(secondPath, false, fileSize, true));

        List<TScanRangeLocations> locations = planCsvRanges(formatName,
                Map.of(CsvFileFormatProperties.PROP_ENCLOSE, "\""), files, List.of(), 3);

        Assertions.assertEquals(2, locations.size());
        Set<String> paths = new HashSet<>();
        for (TScanRangeLocations location : locations) {
            List<TFileRangeDesc> ranges = rangesOf(location);
            Assertions.assertEquals(1, ranges.size());
            TFileRangeDesc range = ranges.get(0);
            Assertions.assertEquals(0L, range.getStartOffset());
            Assertions.assertEquals(fileSize, range.getSize());
            paths.add(range.getPath());
        }
        Assertions.assertEquals(Set.of(firstPath, secondPath), paths);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = FileFormatProperties.FORMAT_CSV)
    void loadSplitsLargeCsvWithoutEnclose(String formatName) throws Exception {
        long fileSize = 3 * Config.min_bytes_per_broker_scanner;
        TBrokerFileStatus file = new TBrokerFileStatus("s3://bucket/data.csv", false, fileSize, true);

        List<TScanRangeLocations> locations = planCsvRanges(formatName,
                Map.of(CsvFileFormatProperties.PROP_TRIM_DOUBLE_QUOTES, "true"), List.of(file), List.of(), 2);

        Assertions.assertEquals(2, locations.size());
        long splitOffset = fileSize / 2 + 1;
        TFileRangeDesc firstRange = rangesOf(locations.get(0)).get(0);
        TFileRangeDesc secondRange = rangesOf(locations.get(1)).get(0);
        Assertions.assertEquals(0L, firstRange.getStartOffset());
        Assertions.assertEquals(splitOffset, firstRange.getSize());
        Assertions.assertEquals(splitOffset, secondRange.getStartOffset());
        Assertions.assertEquals(fileSize - splitOffset, secondRange.getSize());
    }

    @Test
    void loadSkipsEmptyWholeFileAssignmentsAcrossFileGroups() throws Exception {
        long minBytes = Config.min_bytes_per_broker_scanner;
        List<TBrokerFileStatus> firstFiles = List.of(
                new TBrokerFileStatus("s3://bucket/data.csv", false, 4 * minBytes, true),
                new TBrokerFileStatus("s3://bucket/empty1.csv", false, 0, true),
                new TBrokerFileStatus("s3://bucket/empty2.csv", false, 0, true),
                new TBrokerFileStatus("s3://bucket/empty3.csv", false, 0, true));
        List<TBrokerFileStatus> laterFiles = List.of(
                new TBrokerFileStatus("s3://bucket/later1.csv", false, minBytes, true),
                new TBrokerFileStatus("s3://bucket/later2.csv", false, minBytes, true),
                new TBrokerFileStatus("s3://bucket/later3.csv", false, minBytes, true),
                new TBrokerFileStatus("s3://bucket/later4.csv", false, minBytes, true));
        FederationBackendPolicy backendPolicy = Mockito.mock(FederationBackendPolicy.class);
        Iterator<Long> backendIds = Iterators.cycle(1L, 2L, 3L, 4L);
        Mockito.when(backendPolicy.numBackends()).thenReturn(4);
        Mockito.when(backendPolicy.getNextBe())
                .thenAnswer(invocation -> new Backend(backendIds.next(), "127.0.0.1", 9050));

        String format = FileFormatProperties.FORMAT_CSV;
        Map<String, String> properties = Map.of(CsvFileFormatProperties.PROP_ENCLOSE, "\"");
        List<TScanRangeLocations> locations = planCsvRanges(format, properties, firstFiles, List.of(), 1,
                backendPolicy);
        locations.addAll(planCsvRanges(format, properties, laterFiles, List.of(), 1, backendPolicy));

        List<String> plannedPaths = new ArrayList<>();
        for (TScanRangeLocations location : locations) {
            List<TFileRangeDesc> ranges = rangesOf(location);
            Assertions.assertTrue(ranges != null && !ranges.isEmpty(), "empty whole-file scan assignment");
            for (TFileRangeDesc range : ranges) {
                plannedPaths.add(range.getPath());
            }
        }
        List<String> expectedPaths = Stream.concat(firstFiles.stream(), laterFiles.stream())
                .map(TBrokerFileStatus::getPath).sorted().toList();
        Assertions.assertEquals(expectedPaths, plannedPaths.stream().sorted().toList());
    }

    private static List<TFileRangeDesc> rangesOf(TScanRangeLocations location) {
        return location.getScanRange().getExtScanRange().getFileScanRange().getRanges();
    }

    private static List<TScanRangeLocations> planCsvRanges(String formatName, Map<String, String> properties,
            List<TBrokerFileStatus> files, List<String> pathColumns, int loadParallelism) throws Exception {
        FederationBackendPolicy backendPolicy = Mockito.mock(FederationBackendPolicy.class);
        Mockito.when(backendPolicy.getNextBe()).thenReturn(new Backend(1L, "127.0.0.1", 9050));
        Mockito.when(backendPolicy.numBackends()).thenReturn(1);
        return planCsvRanges(formatName, properties, files, pathColumns, loadParallelism, backendPolicy);
    }

    private static List<TScanRangeLocations> planCsvRanges(String formatName, Map<String, String> properties,
            List<TBrokerFileStatus> files, List<String> pathColumns, int loadParallelism,
            FederationBackendPolicy backendPolicy) throws Exception {
        FileFormatProperties format = FileFormatProperties.createFileFormatPropertiesOrDeferred(formatName);
        format.analyzeFileFormatProperties(new HashMap<>(properties), true);
        if (format instanceof DeferredFileFormatProperties deferred) {
            deferred.deferInit(Util.getFileFormatTypeFromPath(files.get(0).getPath()));
        }
        NereidsBrokerFileGroup fileGroup = new NereidsBrokerFileGroup(1L, false, null,
                files.stream().map(TBrokerFileStatus::getPath).toList(), null, null, pathColumns, List.of(),
                null, null, null, null, LoadTask.MergeType.APPEND, null, -1L, false, false, format);
        BrokerDesc brokerDesc = Mockito.mock(BrokerDesc.class);
        Mockito.when(brokerDesc.getFileType()).thenReturn(TFileType.FILE_S3);
        Mockito.when(brokerDesc.getStorageType()).thenReturn(StorageBackend.StorageType.S3);

        NereidsFileGroupInfo fileGroupInfo = new NereidsFileGroupInfo(1L, 2L, Mockito.mock(OlapTable.class),
                brokerDesc, fileGroup, files, files.size(), false, loadParallelism);
        fileGroupInfo.getFileStatusAndCalcInstance(backendPolicy);
        NereidsParamCreateContext context = new NereidsParamCreateContext();
        context.fileGroup = fileGroup;
        context.params = new TFileScanRangeParams();
        context.params.setFileAttributes(format.toTFileAttributes());
        List<TScanRangeLocations> locations = new ArrayList<>();
        fileGroupInfo.createScanRangeLocations(context, backendPolicy, locations);
        return locations;
    }
}
