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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorPartitionInfo;

import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;

import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/** Counts whole data manifests whose partition summaries may intersect a time range. */
final class IcebergManifestRangeBounds {
    static final IcebergManifestRangeBounds UNAVAILABLE =
            new IcebergManifestRangeBounds(List.of(), List.of(), 0, true);

    record TimeRange(LocalDateTime lower, LocalDateTime upper) {
    }

    record ManifestBound(TimeRange range, long rows) {
    }

    private record Endpoint(LocalDateTime time, long rows) {
    }

    private final Prefix starts;
    private final Prefix ends;
    private final long unlocatedRows;
    private final boolean unlocatedUnknown;

    private IcebergManifestRangeBounds(List<Endpoint> starts, List<Endpoint> ends,
            long unlocatedRows, boolean unlocatedUnknown) {
        this.starts = new Prefix(starts);
        this.ends = new Prefix(ends);
        this.unlocatedRows = unlocatedRows;
        this.unlocatedUnknown = unlocatedUnknown;
    }

    static IcebergManifestRangeBounds fromManifests(List<ManifestFile> manifests, Map<Integer, PartitionSpec> specs) {
        List<ManifestBound> bounds = new ArrayList<>();
        for (ManifestFile manifest : manifests) {
            // A legacy manifest can carry a synthesized spec 0 even after being copied into a v2 list.
            if (manifest.sequenceNumber() <= 0) {
                return UNAVAILABLE;
            }
            if (manifest.content() == ManifestContent.DATA) {
                bounds.add(new ManifestBound(timeRange(manifest, specs.get(manifest.partitionSpecId())),
                        liveRows(manifest)));
            }
        }
        return fromBounds(bounds);
    }

    private static long liveRows(ManifestFile manifest) {
        Long added = manifest.addedRowsCount();
        Long existing = manifest.existingRowsCount();
        if (added == null || existing == null || added < 0 || existing < 0
                || added > Long.MAX_VALUE - existing) {
            return ConnectorPartitionInfo.UNKNOWN;
        }
        return added + existing;
    }

    private static TimeRange timeRange(ManifestFile manifest, PartitionSpec spec) {
        List<ManifestFile.PartitionFieldSummary> summaries = manifest.partitions();
        if (spec == null || summaries == null || summaries.size() != 1) {
            return null;
        }
        ManifestFile.PartitionFieldSummary summary = summaries.get(0);
        ByteBuffer lower = summary.lowerBound();
        ByteBuffer upper = summary.upperBound();
        if (lower == null || upper == null || lower.remaining() != Integer.BYTES
                || upper.remaining() != Integer.BYTES) {
            return null;
        }
        Type type = spec.partitionType().fields().get(0).type();
        int min = Conversions.fromByteBuffer(type, lower.duplicate());
        int max = Conversions.fromByteBuffer(type, upper.duplicate());
        if (min > max) {
            return null;
        }
        String transform = spec.fields().get(0).transform().toString();
        try {
            return new TimeRange(IcebergPartitionUtils.timePartitionRange(min, transform).lower(),
                    IcebergPartitionUtils.timePartitionRange(max, transform).upper());
        } catch (DateTimeException e) {
            // A bound outside the time domain cannot prove that any Doris range is disjoint.
            return null;
        }
    }

    static IcebergManifestRangeBounds fromBounds(List<ManifestBound> manifests) {
        List<Endpoint> starts = new ArrayList<>();
        List<Endpoint> ends = new ArrayList<>();
        long totalKnownRows = 0;
        long unlocatedRows = 0;
        boolean unlocatedUnknown = false;
        for (ManifestBound manifest : manifests) {
            long rows = manifest.rows();
            if (rows >= 0) {
                if (rows > Long.MAX_VALUE - totalKnownRows) {
                    return UNAVAILABLE;
                }
                totalKnownRows += rows;
            }
            if (manifest.range() == null) {
                if (rows < 0) {
                    unlocatedUnknown = true;
                } else {
                    unlocatedRows += rows;
                }
            } else {
                starts.add(new Endpoint(manifest.range().lower(), rows));
                ends.add(new Endpoint(manifest.range().upper(), rows));
            }
        }
        Comparator<Endpoint> byTime = Comparator.comparing(Endpoint::time);
        starts.sort(byTime);
        ends.sort(byTime);
        return new IcebergManifestRangeBounds(starts, ends, unlocatedRows, unlocatedUnknown);
    }

    long rowCount(TimeRange range) {
        // Nonempty [start, end) intervals overlap iff start < upper and end > lower.
        int started = starts.search(range.upper(), false);
        int ended = ends.search(range.lower(), true);
        if (unlocatedUnknown || starts.unknown[started] != ends.unknown[ended]) {
            return ConnectorPartitionInfo.UNKNOWN;
        }
        return starts.rows[started] - ends.rows[ended] + unlocatedRows;
    }

    private static final class Prefix {
        private final List<Endpoint> endpoints;
        private final long[] rows;
        private final int[] unknown;

        private Prefix(List<Endpoint> endpoints) {
            this.endpoints = endpoints;
            rows = new long[endpoints.size() + 1];
            unknown = new int[endpoints.size() + 1];
            for (int i = 0; i < endpoints.size(); i++) {
                long count = endpoints.get(i).rows();
                rows[i + 1] = rows[i] + Math.max(0L, count);
                unknown[i + 1] = unknown[i] + (count < 0 ? 1 : 0);
            }
        }

        private int search(LocalDateTime time, boolean inclusive) {
            int low = 0;
            int high = endpoints.size();
            while (low < high) {
                int middle = low + (high - low) / 2;
                int cmp = endpoints.get(middle).time().compareTo(time);
                if (cmp < 0 || (inclusive && cmp == 0)) {
                    low = middle + 1;
                } else {
                    high = middle;
                }
            }
            return low;
        }
    }
}
