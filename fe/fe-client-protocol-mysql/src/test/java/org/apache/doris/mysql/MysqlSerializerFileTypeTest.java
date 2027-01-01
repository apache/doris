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

package org.apache.doris.mysql;

import org.apache.doris.catalog.MysqlColType;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;

public class MysqlSerializerFileTypeTest {
    @Test
    public void testMysqlMetadata() throws Exception {
        Assertions.assertEquals(MysqlColType.MYSQL_TYPE_STRING, PrimitiveType.FILE.toMysqlType());
        Assertions.assertEquals(Integer.MAX_VALUE, Type.FILE.getColumnSize());
        Assertions.assertEquals(Type.FILE.getColumnSize().intValue(), Type.FILE.getColumnStringRepSize());
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeField("f", Type.FILE);
        ByteBuffer packet = serializer.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
        for (int i = 0; i < 6; i++) {
            int length = packet.get() & 0xff;
            packet.position(packet.position() + length);
        }
        Assertions.assertEquals(12, packet.get() & 0xff);
        Assertions.assertEquals(33, packet.getShort());
        long declaredLength = Integer.toUnsignedLong(packet.getInt());
        byte[] inline = new byte[1024 * 1024];
        Arrays.fill(inline, (byte) 0xff);
        String encodedInline = Base64.getEncoder().encodeToString(inline);
        String json = "{\"uri\":null,\"offset\":null,\"size\":null,\"content_type\":null,"
                + "\"checksum\":null,\"inline\":\"" + encodedInline + "\"}";
        Assertions.assertTrue(declaredLength >= json.getBytes(StandardCharsets.UTF_8).length);
        long maxEncodedInline = 4L * ((ScalarType.MAX_VARBINARY_LENGTH + 2L) / 3);
        Assertions.assertTrue(declaredLength >= maxEncodedInline + json.length() - encodedInline.length());
        Assertions.assertTrue(declaredLength > Integer.MAX_VALUE);
        Assertions.assertTrue(declaredLength <= 0xffff_ffffL);
        Assertions.assertEquals(MysqlColType.MYSQL_TYPE_STRING.getCode(), packet.get() & 0xff);
        Assertions.assertEquals(0, packet.getShort());
    }
}
