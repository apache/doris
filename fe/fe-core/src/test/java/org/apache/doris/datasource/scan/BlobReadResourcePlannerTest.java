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

import org.apache.doris.thrift.TBlobReadResource;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TLanceBlobResource;
import org.apache.doris.thrift.TPaimonBlobResource;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

class BlobReadResourcePlannerTest {
    @Test
    void assignsOneDeterministicNamespaceToMixedProvidersAndScans() {
        TBlobReadResource lanceBlobReadResource = new TBlobReadResource().setLanceResource(new TLanceBlobResource()
                .setDatasetUri("s3://bucket/a.lance").setVersion(7).setColumnName("image"));
        TBlobReadResource uncachedPaimonBlobReadResource = new TBlobReadResource().setPaimonResource(
                new TPaimonBlobResource().setFileType(TFileType.FILE_S3).setFileCacheAdmission(false));
        TBlobReadResource cachedPaimonBlobReadResource = new TBlobReadResource().setPaimonResource(
                new TPaimonBlobResource().setFileType(TFileType.FILE_S3));
        TFileScanRangeParams first = new TFileScanRangeParams();
        first.putToBlobReadResources("image", lanceBlobReadResource);
        TFileScanRangeParams second = new TFileScanRangeParams();
        second.putToBlobReadResources("raw.no-cache", uncachedPaimonBlobReadResource);
        second.putToBlobReadResources("raw", cachedPaimonBlobReadResource);
        Map<Integer, TBlobReadResource> resources = BlobReadResourcePlanner.planParams(
                Arrays.asList(first, new TFileScanRangeParams(), second));
        Assertions.assertEquals(3, resources.size());
        Assertions.assertEquals(1, lanceBlobReadResource.getSourceId());
        Assertions.assertEquals(2, cachedPaimonBlobReadResource.getSourceId());
        Assertions.assertEquals(3, uncachedPaimonBlobReadResource.getSourceId());
        Assertions.assertEquals(7, resources.get(1).getLanceResource().getVersion());
        Assertions.assertFalse(resources.get(3).getPaimonResource().isFileCacheAdmission());
        Assertions.assertTrue(resources.get(2).getPaimonResource().isFileCacheAdmission());
        Assertions.assertEquals(resources, BlobReadResourcePlanner.planParams(Arrays.asList(first, second)));
    }

    @Test
    void ignoresOrdinaryScansAndAssignsIdsWithoutVersionGates() {
        Assertions.assertTrue(BlobReadResourcePlanner.planParams(
                Collections.singletonList(new TFileScanRangeParams())).isEmpty());
        TBlobReadResource resource = new TBlobReadResource().setPaimonResource(
                new TPaimonBlobResource().setFileType(TFileType.FILE_HDFS));
        TFileScanRangeParams scan = new TFileScanRangeParams();
        scan.putToBlobReadResources("paimon-range", resource);
        Map<Integer, TBlobReadResource> resources = BlobReadResourcePlanner.planParams(
                Collections.singletonList(scan));
        Assertions.assertEquals(Collections.singletonMap(1, resource), resources);
        Assertions.assertEquals(1, resource.getSourceId());
    }
}
