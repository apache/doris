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

package org.apache.doris.rpc;

import org.apache.doris.thrift.TQueryPlanInfo;

import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** A legacy-readable plan prefix followed by one bounded, versioned authorization trailer. */
public final class ExternalScanPlanCodec {
    private static final byte[] DOMAIN = "DORIS-SCAN-AUTH\u0001".getBytes(StandardCharsets.US_ASCII);
    public static final int MAX_TRAILER_BYTES = 1024;

    private ExternalScanPlanCodec() {
    }

    public static String encode(TQueryPlanInfo plan, int clusterId) throws TException {
        if (plan.isSetAuthorization()) {
            throw new IllegalArgumentException("Plan already contains authorization");
        }
        byte[] payload = new TSerializer().serialize(plan);
        InternalRpcRequestSigner.Authorization authorization = InternalRpcRequestSigner.getInstance()
                .signBytes("open_scanner", 0, clusterId, payload, System.currentTimeMillis(), DOMAIN);
        byte[] key = authorization.publicKey().getBytes(StandardCharsets.US_ASCII);
        byte[] time = authorization.timestamp().getBytes(StandardCharsets.US_ASCII);
        byte[] signature = authorization.signature().getBytes(StandardCharsets.US_ASCII);
        int trailerSize = DOMAIN.length + 6 + key.length + time.length + signature.length;
        if (trailerSize > MAX_TRAILER_BYTES) {
            throw new IllegalStateException("External scan authorization exceeds its wire budget");
        }
        // Old readers stop at the original Thrift STOP. Keep exactly one copy of that
        // payload; signing the domain also prevents cross-version interpretation.
        ByteBuffer trailer = ByteBuffer.allocate(trailerSize);
        trailer.put(DOMAIN);
        for (byte[] field : new byte[][] {key, time, signature}) {
            trailer.putShort((short) field.length).put(field);
        }
        long encodedSize = ((long) payload.length + trailerSize + 2) / 3 * 4;
        ByteArrayOutputStream output = new ByteArrayOutputStream(Math.toIntExact(encodedSize));
        // Stream the two segments through one encoder instead of allocating another
        // plan-sized concatenation buffer for a capability close to the old wire limit.
        try (OutputStream encoder = Base64.getEncoder().wrap(output)) {
            encoder.write(payload);
            encoder.write(trailer.array());
        } catch (IOException e) {
            throw new IllegalStateException("Cannot encode external scan plan", e);
        }
        return output.toString(StandardCharsets.US_ASCII);
    }
}
