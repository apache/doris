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

import org.apache.doris.thrift.TDescriptorTable;
import org.apache.doris.thrift.TPlanFragment;
import org.apache.doris.thrift.TQueryPlanInfo;
import org.apache.doris.thrift.TUniqueId;

import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.Map;

class ExternalScanPlanCodecTest {
    @Test
    void legacyReaderSeesTheSingleUnchangedPlanAndTrailerAuthenticatesExactBytes() throws Exception {
        TQueryPlanInfo plan = new TQueryPlanInfo(new TPlanFragment(new org.apache.doris.thrift.TDataPartition(
                org.apache.doris.thrift.TPartitionType.UNPARTITIONED)), Map.of(), new TDescriptorTable(java.util.List.of()),
                new TUniqueId(1, 2));
        byte[] original = new TSerializer().serialize(plan);
        byte[] encoded = Base64.getDecoder().decode(ExternalScanPlanCodec.encode(plan, 7));
        Assertions.assertTrue(encoded.length <= original.length + ExternalScanPlanCodec.MAX_TRAILER_BYTES);
        Assertions.assertArrayEquals(original, java.util.Arrays.copyOf(encoded, original.length));
        TQueryPlanInfo legacy = new TQueryPlanInfo();
        new TDeserializer().deserialize(legacy, encoded);
        Assertions.assertEquals(plan, legacy);
        assertSignature(encoded, original.length, 7);
    }

    @Test
    void nearLegacyMessageBudgetRetainsSinglePayloadCapacity() throws Exception {
        int oldWireLimit = 100 * 1024 * 1024;
        String content = "x".repeat(oldWireLimit / 4 * 3 - 16 * 1024);
        org.apache.doris.thrift.TTableDescriptor table = new org.apache.doris.thrift.TTableDescriptor(
                1, org.apache.doris.thrift.TTableType.OLAP_TABLE, 0, 0, content, "sample");
        TDescriptorTable descriptors = new TDescriptorTable(java.util.List.of());
        descriptors.setTableDescriptors(java.util.List.of(table));
        TQueryPlanInfo plan = new TQueryPlanInfo(new TPlanFragment(new org.apache.doris.thrift.TDataPartition(
                org.apache.doris.thrift.TPartitionType.UNPARTITIONED)), Map.of(), descriptors, new TUniqueId(1, 2));
        int legacyBytes = Base64.getEncoder().encode(new TSerializer().serialize(plan)).length;
        String encoded = ExternalScanPlanCodec.encode(plan, 7);
        Assertions.assertTrue(legacyBytes > oldWireLimit - 32 * 1024);
        Assertions.assertTrue(encoded.length() <= legacyBytes + 4096);
        TQueryPlanInfo legacy = new TQueryPlanInfo();
        new TDeserializer().deserialize(legacy, Base64.getDecoder().decode(encoded));
        Assertions.assertEquals(content, legacy.getDescTbl().getTableDescriptors().get(0).getTableName());
        Assertions.assertFalse(legacy.isSetAuthorization());
    }

    static void assertSignature(byte[] encoded, int payloadSize, int clusterId) throws Exception {
        ByteBuffer trailer = ByteBuffer.wrap(encoded, payloadSize, encoded.length - payloadSize);
        byte[] domain = "DORIS-SCAN-AUTH\u0001".getBytes(StandardCharsets.US_ASCII);
        byte[] actualDomain = new byte[domain.length];
        trailer.get(actualDomain);
        Assertions.assertArrayEquals(domain, actualDomain);
        String[] fields = new String[3];
        for (int i = 0; i < fields.length; i++) {
            byte[] field = new byte[Short.toUnsignedInt(trailer.getShort())];
            trailer.get(field);
            fields[i] = new String(field, StandardCharsets.US_ASCII);
        }
        Assertions.assertFalse(trailer.hasRemaining());
        MessageDigest hash = MessageDigest.getInstance("SHA-256");
        hash.update(domain);
        hash.update(encoded, 0, payloadSize);
        String signed = "doris-rpc-v1\nopen_scanner\n0\n" + clusterId + "\n" + fields[1] + "\n"
                + Base64.getEncoder().encodeToString(hash.digest());
        Signature verifier = Signature.getInstance("Ed25519");
        verifier.initVerify(KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(
                Base64.getDecoder().decode(fields[0]))));
        verifier.update(signed.getBytes(StandardCharsets.UTF_8));
        Assertions.assertTrue(verifier.verify(Base64.getDecoder().decode(fields[2])));
    }
}
