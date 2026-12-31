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

package org.apache.doris.service.arrowflight;

import org.apache.doris.catalog.TokenManager;
import org.apache.doris.catalog.TokenManager.TokenEntry;
import org.apache.doris.common.Config;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class FlightTicketSignerTest {
    private static final String BODY = "1-2&127.0.0.1&8060";

    @Test
    public void testActiveTokenAndBackendVector() throws Exception {
        TokenManager tokens = new TokenManager();
        List<TokenEntry> entries = ImmutableList.of(new TokenEntry("T1", "flight-test-token"),
                new TokenEntry("T2", "next"));
        tokens.replay(entries, "T1");
        FlightTicketSigner signer = new FlightTicketSigner(tokens.getSnapshot(), 42, 1700000000000L, 300);
        // The same vector is decoded by FlightTicketTest on the BE.
        String expected = BODY + "&v1&42&T1&1700000000000&1700000300000&"
                + "UauPVo4fdnp/JNGzBr8Ts3DLubWc+h42pIh0/26fkY0=";
        Assertions.assertEquals(expected, signer.sign(BODY));

        tokens.replay(entries, "T2");
        Assertions.assertEquals(expected, signer.sign(BODY));
        FlightTicketSigner next = new FlightTicketSigner(tokens.getSnapshot(), 42, 1700000000000L, 300);
        Assertions.assertTrue(next.sign(BODY).startsWith(BODY + "&v1&42&T2&"));
    }

    @Test
    public void testDefaultTicketLastsThreeHours() throws Exception {
        TokenManager.Snapshot snapshot = new TokenManager.Snapshot(
                ImmutableList.of(new TokenEntry("T1", "flight-test-token")), "T1");
        FlightTicketSigner signer = new FlightTicketSigner(snapshot, 42, 1700000000000L,
                Config.arrow_flight_ticket_lifetime_seconds);
        Assertions.assertEquals(BODY + "&v1&42&T1&1700000000000&1700010800000&"
                + "IVRnKeP+uBSxQYYSwAMhfxhf+/XE48DJQ+6disQw3Rw=", signer.sign(BODY));
    }

    @Test
    public void testMissingSnapshotCannotProduceUnsignedTicket() {
        Assertions.assertThrows(IllegalStateException.class, () -> new FlightTicketSigner(null, 42, 1000, 300));
    }
}
