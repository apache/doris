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

import org.apache.doris.planner.ScanNode;
import org.apache.doris.thrift.TBlobReadResource;
import org.apache.doris.thrift.TFileScanRangeParams;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Assigns connector-declared BLOB resources a single namespace across all query fragments. */
public final class BlobReadResourcePlanner {
    private BlobReadResourcePlanner() {
    }

    public static Map<Integer, TBlobReadResource> plan(Collection<? extends ScanNode> scans) {
        Map<Integer, FileQueryScanNode> ordered = new TreeMap<>();
        for (ScanNode scan : scans) {
            if (scan instanceof FileQueryScanNode) {
                ordered.put(scan.getId().asInt(), (FileQueryScanNode) scan);
            }
        }
        List<TFileScanRangeParams> params = new ArrayList<>();
        for (FileQueryScanNode scan : ordered.values()) {
            params.add(scan.getFileScanRangeParams());
        }
        Map<Integer, TBlobReadResource> resources = planParams(params);
        for (FileQueryScanNode scan : ordered.values()) {
            scan.prepareBlobReadResources();
        }
        return resources;
    }

    static Map<Integer, TBlobReadResource> planParams(Collection<TFileScanRangeParams> scans) {
        Map<Integer, TBlobReadResource> resources = new TreeMap<>();
        for (TFileScanRangeParams scan : scans) {
            if (!scan.isSetBlobReadResources() || scan.getBlobReadResources().isEmpty()) {
                continue;
            }
            for (TBlobReadResource resource : new TreeMap<>(scan.getBlobReadResources()).values()) {
                int sourceId = Math.addExact(resources.size(), 1);
                resource.setSourceId(sourceId);
                resources.put(sourceId, resource);
            }
        }
        return resources;
    }
}
