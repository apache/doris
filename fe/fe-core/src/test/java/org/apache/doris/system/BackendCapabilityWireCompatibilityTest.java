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

import org.apache.doris.thrift.TBackendInfo;

import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TCompactProtocol;
import org.apache.thrift.protocol.TField;
import org.apache.thrift.protocol.TProtocol;
import org.apache.thrift.protocol.TProtocolFactory;
import org.apache.thrift.protocol.TStruct;
import org.apache.thrift.protocol.TType;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;

class BackendCapabilityWireCompatibilityTest {
    @Test
    void rustWriterCapabilityUsesIndependentOptionalField() throws Exception {
        Assertions.assertEquals("supports_paimon_rust_writer", TBackendInfo._Fields.findByThriftId(16).getFieldName());
        Assertions.assertEquals(TType.BOOL,
                TBackendInfo.metaDataMap.get(TBackendInfo._Fields.findByThriftId(16)).valueMetaData.type);
        for (TProtocolFactory factory : protocols()) {
            for (boolean writer : new boolean[] {false, true}) {
                TBackendInfo original = new TBackendInfo(1, 2).setSupportsPaimonRustWriter(writer);
                TBackendInfo decoded = new TBackendInfo();
                new TDeserializer(factory).deserialize(decoded, new TSerializer(factory).serialize(original));
                Assertions.assertTrue(decoded.isSetSupportsPaimonRustWriter());
                Assertions.assertEquals(writer, decoded.isSupportsPaimonRustWriter());
                Assertions.assertFalse(decoded.isSetSupportsLanceApproxMode());
                Assertions.assertFalse(decoded.isSetNativeFileEncryptionVersion());
                Assertions.assertFalse(decoded.isSetSupportsNativeAvroReader());
            }
        }
    }

    @Test
    void readerV2UsesAnIndependentOptionalIntegerVersion() throws Exception {
        Assertions.assertEquals("paimon_rust_reader_version", TBackendInfo._Fields.findByThriftId(17).getFieldName());
        Assertions.assertEquals(TType.I32,
                TBackendInfo.metaDataMap.get(TBackendInfo._Fields.findByThriftId(17)).valueMetaData.type);
        for (TProtocolFactory factory : protocols()) {
            for (int version : new int[] {0, 1, 2, 99}) {
                TBackendInfo input = new TBackendInfo(1, 2).setPaimonRustReaderVersion(version);
                TBackendInfo output = new TBackendInfo();
                new TDeserializer(factory).deserialize(output, new TSerializer(factory).serialize(input));
                Assertions.assertEquals(version, output.getPaimonRustReaderVersion());
                Assertions.assertFalse(output.isSetSupportsPaimonRustWriter());
                Assertions.assertFalse(output.isSetSupportsPaimonRustReader());
            }
        }
    }

    @Test
    void masterCapabilityFieldIdsKeepIndependentMeanings() {
        Assertions.assertEquals("supports_lance_approx_mode", TBackendInfo._Fields.findByThriftId(13).getFieldName());
        Assertions.assertEquals("native_file_encryption_version", TBackendInfo._Fields.findByThriftId(14).getFieldName());
        Assertions.assertEquals("supports_native_avro_reader", TBackendInfo._Fields.findByThriftId(15).getFieldName());
        Assertions.assertEquals(TType.BOOL,
                TBackendInfo.metaDataMap.get(TBackendInfo._Fields.findByThriftId(15)).valueMetaData.type);
        Assertions.assertEquals(TType.BOOL,
                TBackendInfo.metaDataMap.get(TBackendInfo._Fields.findByThriftId(13)).valueMetaData.type);
        Assertions.assertEquals(TType.I32,
                TBackendInfo.metaDataMap.get(TBackendInfo._Fields.findByThriftId(14)).valueMetaData.type);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void binaryAndCompactRoundTripsPreserveAllCapabilitiesIndependently(boolean avro) throws Exception {
        for (TProtocolFactory factory : protocols()) {
            for (boolean lance : new boolean[] {false, true}) {
                for (int encryption : new int[] {0, 2}) {
                    TBackendInfo original = new TBackendInfo(1, 2)
                            .setSupportsLanceApproxMode(lance)
                            .setSupportsNativeFileEncryption(encryption > 0)
                            .setNativeFileEncryptionVersion(encryption).setSupportsNativeAvroReader(avro);
                    TBackendInfo decoded = new TBackendInfo();
                    new TDeserializer(factory).deserialize(decoded, new TSerializer(factory).serialize(original));
                    Assertions.assertTrue(decoded.isSetSupportsLanceApproxMode());
                    Assertions.assertTrue(decoded.isSetNativeFileEncryptionVersion());
                    Assertions.assertEquals(lance, decoded.isSupportsLanceApproxMode());
                    Assertions.assertTrue(decoded.isSetSupportsNativeAvroReader());
                    Assertions.assertEquals(avro, decoded.isSupportsNativeAvroReader());
                    Assertions.assertEquals(encryption, decoded.getNativeFileEncryptionVersion());
                    Assertions.assertEquals(encryption > 0, decoded.isSupportsNativeFileEncryption());
                }
            }
        }
    }

    @Test
    void unmergedIntegerField13CannotAuthorizeEitherExpandedCapability() throws Exception {
        for (TProtocolFactory factory : protocols()) {
            TMemoryBuffer bytes = new TMemoryBuffer(128);
            TProtocol protocol = factory.getProtocol(bytes);
            protocol.writeStructBegin(new TStruct("TBackendInfo"));
            protocol.writeFieldBegin(new TField("be_port", TType.I32, (short) 1));
            protocol.writeI32(1);
            protocol.writeFieldEnd();
            protocol.writeFieldBegin(new TField("http_port", TType.I32, (short) 2));
            protocol.writeI32(2);
            protocol.writeFieldEnd();
            protocol.writeFieldBegin(new TField("supports_native_file_encryption", TType.BOOL, (short) 12));
            protocol.writeBool(true);
            protocol.writeFieldEnd();
            // An unmerged PME peer used I32 field 13; the master Lance BOOL field must skip that payload.
            protocol.writeFieldBegin(new TField("native_file_encryption_version", TType.I32, (short) 13));
            protocol.writeI32(2);
            protocol.writeFieldEnd();
            protocol.writeFieldStop();
            protocol.writeStructEnd();
            TBackendInfo decoded = new TBackendInfo();
            new TDeserializer(factory).deserialize(decoded, Arrays.copyOf(bytes.getArray(), bytes.length()));
            Assertions.assertTrue(decoded.isSupportsNativeFileEncryption());
            Assertions.assertFalse(decoded.isSetSupportsLanceApproxMode());
            Assertions.assertFalse(decoded.isSupportsLanceApproxMode());
            Assertions.assertFalse(decoded.isSetNativeFileEncryptionVersion());
            Assertions.assertFalse(decoded.isSetSupportsNativeAvroReader());
            Assertions.assertEquals(0, decoded.getNativeFileEncryptionVersion());
        }
    }

    @Test
    void legacyBooleanOnlyHeartbeatDoesNotAcquireAnEncryptionVersion() throws Exception {
        for (TProtocolFactory factory : protocols()) {
            TBackendInfo original = new TBackendInfo(1, 2).setSupportsNativeFileEncryption(true)
                    .setSupportsLanceApproxMode(true);
            TBackendInfo decoded = new TBackendInfo();
            new TDeserializer(factory).deserialize(decoded, new TSerializer(factory).serialize(original));
            Assertions.assertTrue(decoded.isSupportsNativeFileEncryption());
            Assertions.assertTrue(decoded.isSupportsLanceApproxMode());
            Assertions.assertFalse(decoded.isSetNativeFileEncryptionVersion());
            Assertions.assertFalse(decoded.isSetSupportsNativeAvroReader());
            Assertions.assertEquals(0, decoded.getNativeFileEncryptionVersion());
        }
    }

    @Test
    void oldAvroBooleanAtField14CannotAuthorizeTheRebasedCapabilities() throws Exception {
        for (TProtocolFactory factory : protocols()) {
            TMemoryBuffer bytes = new TMemoryBuffer(128);
            TProtocol protocol = factory.getProtocol(bytes);
            protocol.writeStructBegin(new TStruct("TBackendInfo"));
            protocol.writeFieldBegin(new TField("be_port", TType.I32, (short) 1));
            protocol.writeI32(1);
            protocol.writeFieldEnd();
            protocol.writeFieldBegin(new TField("http_port", TType.I32, (short) 2));
            protocol.writeI32(2);
            protocol.writeFieldEnd();
            // Before rebase, the proposed Avro field collided with master's encryption version.
            protocol.writeFieldBegin(new TField("supports_native_avro_reader", TType.BOOL, (short) 14));
            protocol.writeBool(true);
            protocol.writeFieldEnd();
            protocol.writeFieldStop();
            protocol.writeStructEnd();
            TBackendInfo decoded = new TBackendInfo();
            new TDeserializer(factory).deserialize(decoded, Arrays.copyOf(bytes.getArray(), bytes.length()));
            Assertions.assertFalse(decoded.isSetNativeFileEncryptionVersion());
            Assertions.assertFalse(decoded.isSetSupportsNativeAvroReader());
            Assertions.assertFalse(decoded.isSetSupportsPaimonRustWriter());
        }
    }

    private static List<TProtocolFactory> protocols() {
        return List.of(new TBinaryProtocol.Factory(), new TCompactProtocol.Factory());
    }
}
