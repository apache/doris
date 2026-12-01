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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.system.SystemInfoService.HostInfo;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

class InternalRpcRequestKeyTest {
    @Test
    void colocatedFrontendsKeepDistinctSigningAuthorities() {
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getSelfNode()).thenReturn(new HostInfo("frontend.example", 9010));
        Mockito.when(env.getFrontendInfos()).thenCallRealMethod();
        Frontend local = new Frontend(FrontendNodeType.FOLLOWER, "local", "frontend.example", 9010);
        Frontend other = new Frontend(FrontendNodeType.FOLLOWER, "other", "frontend.example", 9011);
        other.handleHbResponse(new FrontendHbResponse("other", 9031, 9021, 8071,
                1, 100, "test version", 1, List.of(), 1, "").withRpcPublicKey("other public key"), true);
        var frontends = new ConcurrentHashMap<String, Frontend>();
        frontends.put("local", local);
        frontends.put("other", other);
        Deencapsulation.setField(env, "frontends", frontends);
        Assertions.assertEquals("other public key", env.getFrontendInfos().stream()
                .filter(info -> info.getCoordinatorAddress().getPort() == 9021)
                .findFirst().orElseThrow().getRpcPublicKey());
    }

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
