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

package org.apache.doris.system;

import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.thrift.HeartbeatServiceConstants;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class HeartbeatFlagsTest {
    @Test
    void advertisesUtcPartitionsWithoutChangingRowsetFlags() {
        String original = GlobalVariable.defaultRowsetType;
        try {
            for (String rowset : new String[] {"alpha", "beta"}) {
                GlobalVariable.defaultRowsetType = rowset;
                long flags = new HeartbeatFlags().getHeartbeatFlags();
                Assertions.assertNotEquals(0L,
                        flags & HeartbeatServiceConstants.USE_UTC_TIMESTAMPTZ_AUTO_PARTITION_BIT);
                Assertions.assertNotEquals(0L,
                        flags & HeartbeatServiceConstants.IS_SET_DEFAULT_ROWSET_TO_BETA_BIT);
            }
        } finally {
            GlobalVariable.defaultRowsetType = original;
        }
    }
}
