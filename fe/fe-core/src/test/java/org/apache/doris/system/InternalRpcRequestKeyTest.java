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

import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.gson.GsonUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;

class InternalRpcRequestKeyTest {
    @Test
    void publicKeySurvivesHeartbeatReplayAndFrontendImage() throws Exception {
        FrontendHbResponse response = new FrontendHbResponse("frontend", 9030, 9020, 8070,
                1, 100, "test version", 1, List.of(), 1, "").withRpcPublicKey("test public key");
        FrontendHbResponse replayed = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(response),
                FrontendHbResponse.class);
        Assertions.assertEquals("test public key", replayed.getRpcPublicKey());
        Frontend frontend = new Frontend(FrontendNodeType.OBSERVER, "frontend", "frontend.example", 9010);
        frontend.handleHbResponse(replayed, true);
        Assertions.assertEquals("test public key", frontend.getRpcPublicKey());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        frontend.write(new DataOutputStream(bytes));
        Frontend fromImage = Frontend.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        Assertions.assertEquals("test public key", fromImage.getRpcPublicKey());
        response.withRpcPublicKey("replacement public key");
        frontend.handleHbResponse(response, true);
        Assertions.assertEquals("replacement public key", frontend.getRpcPublicKey());
        response.withRpcPublicKey(null);
        frontend.handleHbResponse(response, true);
        Assertions.assertNull(frontend.getRpcPublicKey());
    }
}
