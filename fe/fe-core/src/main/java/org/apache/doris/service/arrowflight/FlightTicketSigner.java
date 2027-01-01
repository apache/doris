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

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** One signer per GetFlightInfo so all BE endpoints use the same active token across a rotation. */
final class FlightTicketSigner {
    private static final byte[] KEY_DOMAIN = "doris/flight-ticket/key/v1".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PAYLOAD_DOMAIN =
            "doris/flight-ticket/payload/v1\0".getBytes(StandardCharsets.UTF_8);

    private final Mac mac;
    private final String metadata;

    FlightTicketSigner(TokenManager.Snapshot snapshot, int clusterId, long nowMs, int lifetimeSeconds)
            throws GeneralSecurityException {
        // A follower may still be waiting for its first token snapshot during an upgrade.
        if (snapshot == null) {
            throw new IllegalStateException("Flight signing token is not ready");
        }
        TokenManager.TokenEntry active = snapshot.getActiveToken();
        metadata = "&v1&" + clusterId + "&" + active.getTokenId() + "&" + nowMs + "&"
                + (nowMs + lifetimeSeconds * 1000L);
        mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(active.getToken().getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] ticketKey = mac.doFinal(KEY_DOMAIN);
        mac.init(new SecretKeySpec(ticketKey, "HmacSHA256"));
    }

    String sign(String ticketBody) {
        String payload = ticketBody + metadata;
        mac.update(PAYLOAD_DOMAIN);
        byte[] signature = mac.doFinal(payload.getBytes(StandardCharsets.UTF_8));
        return payload + "&" + Base64.getEncoder().encodeToString(signature);
    }
}
