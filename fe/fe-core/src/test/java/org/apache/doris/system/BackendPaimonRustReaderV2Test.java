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

import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.resource.Tag;
import org.apache.doris.thrift.TBackendInfo;

import com.google.gson.JsonObject;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TCompactProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class BackendPaimonRustReaderV2Test {
    @Test
    void optionalCapabilitySurvivesOnlyAnExplicitWireReport() throws Exception {
        Assertions.assertEquals("supports_paimon_rust_reader_v2",
                TBackendInfo._Fields.findByThriftId(16).getFieldName());
        TBackendInfo report = new TBackendInfo(1, 2);
        TCompactProtocol.Factory protocol = new TCompactProtocol.Factory();
        for (Boolean advertised : new Boolean[] {null, true, false}) {
            if (advertised != null) {
                report.setSupportsPaimonRustReaderV2(advertised);
            }
            TBackendInfo decoded = new TBackendInfo();
            new TDeserializer(protocol).deserialize(decoded, new TSerializer(protocol).serialize(report));
            Assertions.assertEquals(advertised != null, decoded.isSetSupportsPaimonRustReaderV2());
            Assertions.assertEquals(Boolean.TRUE.equals(advertised), decoded.isSupportsPaimonRustReaderV2());
        }
    }

    @Test
    void requireFreshCapabilityAfterUpgradeAndDowngrade() {
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        BackendHbResponse legacy = new BackendHbResponse(1, 9060, 8040, 8060, System.currentTimeMillis(),
                1000, "test-version", Tag.VALUE_MIX, 0, 0, false, 8070);
        legacy.setPaimonRustReaderSupported(true);
        backend.handleHbResponse(legacy, false);
        Assertions.assertFalse(backend.getConnectorCapabilities().contains("paimon-rust-reader-v2"));
        JsonObject current = GsonUtils.GSON.toJsonTree(legacy).getAsJsonObject();
        current.addProperty("supportsPaimonRustReaderV2", true);
        backend.handleHbResponse(GsonUtils.GSON.fromJson(current, BackendHbResponse.class), true);
        Assertions.assertTrue(backend.getConnectorCapabilities().contains("paimon-rust-reader-v2"));
        Backend restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(backend), Backend.class);
        Assertions.assertFalse(restored.getConnectorCapabilities().contains("paimon-rust-reader-v2"));
        backend.handleHbResponse(legacy, false);
        Assertions.assertFalse(backend.getConnectorCapabilities().contains("paimon-rust-reader-v2"));
        Assertions.assertTrue(backend.getConnectorCapabilities().contains("paimon-rust-reader"));
    }
}
