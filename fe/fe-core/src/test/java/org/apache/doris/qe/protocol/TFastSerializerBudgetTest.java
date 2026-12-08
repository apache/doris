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

package org.apache.doris.qe.protocol;

import org.apache.doris.thrift.TFileEncryptionInfo;

import org.apache.thrift.protocol.TCompactProtocol;
import org.apache.thrift.protocol.TProtocolFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Constructor;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Map;

class TFastSerializerBudgetTest {
    @Test
    void encryptedPayloadBudgetStopsRepeatedKeysAndAllowsSerializerReuse() throws Exception {
        Constructor<TFastSerializer> constructor = Assertions.assertDoesNotThrow(() ->
                TFastSerializer.class.getConstructor(int.class, TProtocolFactory.class, int.class));
        TFastSerializer bounded = constructor.newInstance(16, new TCompactProtocol.Factory(), 4096);
        Map<Integer, ByteBuffer> keys = new LinkedHashMap<>();
        ByteBuffer shared = ByteBuffer.wrap(new byte[32]);
        for (int ordinal = 0; ordinal < 1024; ordinal++) {
            keys.put(ordinal, shared);
        }
        TFileEncryptionInfo wide = new TFileEncryptionInfo().setVersion(2).setKey(new byte[16])
                .setAadPrefix(new byte[0]).setColumnKeys(keys);
        Assertions.assertTrue(new TFastSerializer(16, new TCompactProtocol.Factory()).serialize(wide).size() > 4096);
        RuntimeException failure = Assertions.assertThrows(RuntimeException.class, () -> bounded.serialize(wide));
        Assertions.assertTrue(failure.getMessage().contains("FRAGMENT_TOO_LARGE"));
        TFileEncryptionInfo small = new TFileEncryptionInfo().setVersion(2).setKey(new byte[16])
                .setAadPrefix(new byte[0]);
        Assertions.assertEquals(new TFastSerializer(16, new TCompactProtocol.Factory()).serialize(small),
                bounded.serialize(small));
    }
}
