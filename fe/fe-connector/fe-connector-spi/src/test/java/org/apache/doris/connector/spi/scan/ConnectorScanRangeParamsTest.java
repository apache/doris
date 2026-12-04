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

package org.apache.doris.connector.spi.scan;

import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;

public class ConnectorScanRangeParamsTest {
    @Test
    public void sharedParamsOverloadRetainsExistingConnectorOverrides() {
        ConnectorScanRange range = new ConnectorScanRange() {
            @Override
            public Map<String, String> getProperties() {
                return Collections.emptyMap();
            }

            @Override
            public void populateRangeParams(TTableFormatFileDesc formatDesc, TFileRangeDesc rangeDesc) {
                formatDesc.setTableFormatType("existing-format");
                rangeDesc.setPath("existing-path");
            }
        };
        TTableFormatFileDesc formatDesc = new TTableFormatFileDesc();
        TFileRangeDesc rangeDesc = new TFileRangeDesc();
        TFileScanRangeParams shared = new TFileScanRangeParams();
        range.populateRangeParams(formatDesc, rangeDesc, shared);
        Assertions.assertEquals("existing-format", formatDesc.getTableFormatType());
        Assertions.assertEquals("existing-path", rangeDesc.getPath());
        Assertions.assertEquals(new TFileScanRangeParams(), shared);
    }
}
